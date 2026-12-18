//! Single-part checkpoint reconstruction using shared metadata planning and action replay.

use std::sync::Arc;
use std::time::Instant;

use url::Url;

use super::metrics::CheckpointMetricsReport;
use super::{CheckpointInfo, CheckpointWriter, LastCheckpointHintStats, WrittenCheckpointInfo};
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{MetadataPlanner, VERSION};
use crate::actions::{Metadata, Protocol};
use crate::expressions::{Expression as Expr, Predicate, col, column_name, lit};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::metrics::{
    CheckpointHintWriteMetrics, CheckpointWriteMetrics, DeclarativeCheckpointHintWriteOutcome,
    DeclarativeCheckpointWriteOutcome, DeclarativeCheckpointWriteReport, MetricContext, MetricId,
    emit_declarative_checkpoint_write_completed,
};
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{IoOperation, Operation, Plan, PlanBuilder, PlanExecutor, PlanExecutorExt};
use crate::scan::{PartitionValuesOptions, StatsOptions};
use crate::schema::{SchemaRef, ToSchema};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::{
    DeltaError, Engine, FileMeta, FileMetaRaw, KernelError, KernelResult, Result, SnapshotRef,
    Version,
};

// Maximum allowed checkpoint schema size in UTF-16 code units.
const CHECKPOINT_SCHEMA_THRESHOLD: usize = 20_000;

const NUM_ACTIONS: &str = "numActions";
const NUM_ADDS: &str = "numOfAddFiles";
const NUM_PROTOCOLS: &str = "numProtocols";
const NUM_METADATA: &str = "numMetadata";
const NUM_REMOVES: &str = "numRemoves";

impl CheckpointWriter {
    /// Writes and validates a V1 checkpoint, then atomically publishes its `_last_checkpoint` hint
    /// unless this writer's snapshot records a newer checkpoint.
    ///
    /// Uses the table's checkpoint statistics settings and partition schema.
    /// Fails if this version is checkpointed or the target file exists.
    /// The executor must write hints atomically. If the hint write fails, the checkpoint remains.
    ///
    /// Returns a new snapshot with the written checkpoint and its metadata cached. If a newer
    /// hint prevents publication, returns the original snapshot.
    ///
    /// Emits exactly one [`crate::metrics::MetricEvent::DeclarativeCheckpointWriteCompleted`] for
    /// every outcome, with stage timings, validated output and hint outcome, including partial
    /// state on errors.
    pub fn write_declarative_checkpoint(&self, engine: &dyn Engine) -> Result<SnapshotRef> {
        let Some((_, snapshot)) = self.write_with_plan(engine, None)? else {
            return Err(KernelError::FileAlreadyExists(self.checkpoint_path()?.to_string()).into());
        };
        Ok(snapshot)
    }

    #[tracing::instrument(
        name = "checkpoint.write_declarative",
        skip_all,
        fields(enable_call_frame, metric_context, version = self.snapshot.version()),
        err
    )]
    pub(crate) fn write_with_plan(
        &self,
        engine: &dyn Engine,
        snapshot_write: Option<(Arc<dyn PlanExecutor>, &CheckpointMetricsReport<'_>)>,
    ) -> Result<Option<(WrittenCheckpointInfo, SnapshotRef)>> {
        self.with_declarative_checkpoint_write_report(|report| {
            let (executor, snapshot_metrics) = match snapshot_write {
                Some((executor, metrics)) => (executor, Some(metrics)),
                None => (engine.require_plan_executor()?, None),
            };
            if !self.schema_context.is_v2
                && let Some(checkpoint) =
                    self.snapshot.log_segment().listed.checkpoint_parts.first()
                && checkpoint.version == self.snapshot.version()
            {
                report.outcome = DeclarativeCheckpointWriteOutcome::FileAlreadyExists;
                return Err(KernelError::FileAlreadyExists(
                    checkpoint.location.location.to_string(),
                )
                .into());
            }
            let (plan, checkpoint_schema) = self.plan_checkpoint_write(engine, report)?;
            let result = match Self::execute_checkpoint_plan(executor.as_ref(), plan, report) {
                Err(error)
                    if snapshot_metrics.is_some()
                        && matches!(
                            error.without_backtrace(),
                            KernelError::FileAlreadyExists(_)
                        ) =>
                {
                    return Ok(None);
                }
                other => other?,
            };
            report.outcome = DeclarativeCheckpointWriteOutcome::ValidationError;
            if let Some(metrics) = snapshot_metrics {
                metrics.record_plan_output(result.size_in_bytes, 0);
            }
            let info = result.validate(self)?;
            if let Some(metrics) = snapshot_metrics {
                metrics.record_duration();
            }
            let snapshot = self.snapshot.with_written_checkpoint(
                &info,
                self.checkpoint_type(),
                snapshot_metrics.is_none() && self.snapshot.skipped_new_checkpoints(),
            )?;
            let hint = self.write_checkpoint_hint(
                executor.as_ref(),
                &info.last_checkpoint_stats,
                checkpoint_schema.clone(),
                report,
            )?;
            let updated = match hint {
                Some(hint) if !self.schema_context.is_v2 => {
                    snapshot.with_new_checkpoint_info(CheckpointInfo {
                        checkpoint_type: self.checkpoint_type(),
                        leaf_checkpoint_schema: checkpoint_schema,
                        sidecars: [].into(),
                        size_in_bytes: info.file_meta.size,
                        last_checkpoint: Box::new(hint),
                    })
                }
                None if snapshot_metrics.is_none() => self.snapshot.clone(),
                Some(_) | None => Arc::new(snapshot),
            };
            Ok(Some((info, updated)))
        })
    }

    /// Replays the action rows before layout-specific metadata is added.
    ///
    /// Shares source planning and typed metadata conversion with scans. File writing remains
    /// with the caller. Statistics and parsed partition values follow the writer's configuration.
    #[cfg(test)]
    pub(crate) fn checkpoint_rows_plan(&self, engine: &dyn Engine) -> KernelResult<Plan> {
        let mut report = DeclarativeCheckpointWriteReport::new(
            MetricContext::new(MetricId::new()),
            self.snapshot.version(),
            self.checkpoint_type(),
        );
        let predecessor = self.get_or_load_checkpoint_info(engine, &mut report)?;
        self.plan_checkpoint_replay(ActionSet::ALL, predecessor, &mut report)?
            .build()
    }

    fn with_declarative_checkpoint_write_report<T>(
        &self,
        write: impl FnOnce(&mut DeclarativeCheckpointWriteReport) -> Result<T>,
    ) -> Result<T> {
        let start = Instant::now();
        let metric_context = MetricContext {
            table_id: Some(self.snapshot.table_configuration().metadata().id().into()),
            table_path: Some(self.snapshot.table_root().as_str().into()),
            ..MetricContext::new(MetricId::new())
        };
        tracing::Span::current().record("metric_context", tracing::field::debug(&metric_context));
        let mut report = DeclarativeCheckpointWriteReport::new(
            metric_context,
            self.snapshot.version(),
            self.checkpoint_type(),
        );
        let result = write(&mut report);
        report.duration_ns = elapsed_ns(start);
        emit_declarative_checkpoint_write_completed(&report);
        result
    }

    fn plan_checkpoint_write(
        &self,
        engine: &dyn Engine,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<(Plan, SchemaRef)> {
        let stage = Instant::now();
        let result = (|| {
            let predecessor = self.get_or_load_checkpoint_info(engine, report)?;
            let (result, schema) = self.single_part_checkpoint_plan(predecessor, report)?;
            let plan = result.build()?;
            report.planning.num_plan_nodes = plan.nodes.len() as u64;
            Ok((plan, schema))
        })();
        report.planning.duration_ns = elapsed_ns(stage);
        result
    }

    fn single_part_checkpoint_plan(
        &self,
        predecessor: Option<Arc<CheckpointInfo>>,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<(PlanBuilder, SchemaRef)> {
        let actions = self.plan_checkpoint_replay(ActionSet::ALL, predecessor, report)?;
        let schema = actions.schema().clone();
        let stats = root_aggregates().into_iter().chain(file_aggregates());
        let write =
            WriteParquet::new(schema.clone(), self.checkpoint_path()?).with_stats_agg(stats);
        let root = PlanBuilder::write_parquet([actions], write)?;
        let result = checkpoint_result(root, col!(NUM_ACTIONS), col!("size"))?;
        Ok((result, schema))
    }

    fn execute_checkpoint_plan(
        executor: &dyn PlanExecutor,
        plan: Plan,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<CheckpointResult> {
        report.outcome = DeclarativeCheckpointWriteOutcome::ExecutionError;
        let stage = Instant::now();
        let result = executor.execute_plan_into(plan);
        report.execution_duration_ns = elapsed_ns(stage);
        if let Err(error) = &result
            && matches!(error.without_backtrace(), KernelError::FileAlreadyExists(_))
        {
            report.outcome = DeclarativeCheckpointWriteOutcome::FileAlreadyExists;
        }
        result
    }

    /// Publishes the hint unless this snapshot records a newer checkpoint.
    fn write_checkpoint_hint(
        &self,
        executor: &dyn PlanExecutor,
        statistics: &LastCheckpointHintStats,
        checkpoint_schema: SchemaRef,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<Option<LastCheckpointHint>> {
        let output = CheckpointWriteMetrics {
            num_actions: statistics.num_actions as u64,
            num_add_files: statistics.num_of_add_files as u64,
            size_in_bytes: statistics.size_in_bytes as u64,
        };
        let mut metrics = CheckpointHintWriteMetrics::default();
        let stage = Instant::now();
        let published = (|| {
            if let Some(hint_version) = self.snapshot.log_segment().last_checkpoint_version()
                && hint_version > self.snapshot.version()
            {
                return Ok(None);
            }
            let hint =
                statistics.to_last_checkpoint_hint(self.snapshot.version(), checkpoint_schema)?;
            let bytes = serde_json::to_vec(&hint).map_err(KernelError::from)?;
            metrics.serialized_size_bytes = bytes.len() as u64;
            executor
                .execute_op(Operation::IoOperation(IoOperation::write_bytes(
                    LastCheckpointHint::path(&self.snapshot.log_segment().log_root)?,
                    bytes.into(),
                    /* overwrite */ true,
                )))
                .and_then(|result| result.into_unit())?;
            Ok(Some(hint))
        })();
        metrics.duration_ns = elapsed_ns(stage);
        let hint = match &published {
            Ok(None) => DeclarativeCheckpointHintWriteOutcome::SkippedNewer(metrics),
            Ok(Some(_)) => DeclarativeCheckpointHintWriteOutcome::Written(metrics),
            Err(_) => DeclarativeCheckpointHintWriteOutcome::Failed(metrics),
        };
        report.outcome = DeclarativeCheckpointWriteOutcome::CheckpointWritten { output, hint };
        published
    }

    fn get_or_load_checkpoint_info(
        &self,
        engine: &dyn Engine,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<Option<Arc<CheckpointInfo>>> {
        if self.schema_context.is_v2 {
            return Err(KernelError::unsupported(
                "This plan requires a V1 checkpoint writer",
            ));
        }
        self.snapshot
            .checkpoint_info_with_metrics(engine)
            .map(|resolved| {
                report.planning.input_checkpoint = Some(resolved.metrics);
                resolved.result
            })
            .transpose()
    }

    fn plan_checkpoint_replay(
        &self,
        actions: ActionSet,
        predecessor: Option<Arc<CheckpointInfo>>,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<PlanBuilder> {
        let mut planner = self
            .metadata_planner(actions)?
            .with_checkpoint_info(predecessor);
        let result = planner.replay();
        report.planning.record_replay(planner.report());
        // Retention follows replay so expired tombstones still suppress older state.
        let plan = result?;
        let retention = if actions.contains_non_content_actions() {
            non_content_retention_predicate(self.get_transaction_expiration_timestamp()?)
        } else {
            Predicate::TRUE
        };
        if actions.contains_content_actions() {
            plan.filter(Predicate::and(
                file_retention_predicate(self.deleted_file_retention_timestamp()?),
                retention,
            ))?
            .project_patch(checkpoint_file_projection)
        } else {
            plan.filter(retention)?
                .project_patch(|patch| patch.drop(VERSION))
        }
    }

    /// Configures metadata replay using this writer's output representations and schemas.
    fn metadata_planner(&self, actions: ActionSet) -> KernelResult<MetadataPlanner<'_>> {
        let context = &self.schema_context;
        let config = self.snapshot.table_configuration();
        let segment = self.snapshot.log_segment();
        if !actions.contains_content_actions() {
            return Ok(MetadataPlanner::new(segment, actions, false));
        }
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

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
struct CheckpointResult {
    num_actions: i64,
    size_in_bytes: i64,
    num_of_add_files: i64,
    root: FileMetaRaw,
    protocol: Option<Protocol>,
    meta_data: Option<Metadata>,
    num_protocols: i64,
    num_metadata: i64,
    num_removes: i64,
}

impl CheckpointResult {
    fn validate(self, writer: &CheckpointWriter) -> Result<WrittenCheckpointInfo> {
        let version = writer.snapshot.version();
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
        let statistics = LastCheckpointHintStats {
            num_actions: self.num_actions,
            size_in_bytes: self.size_in_bytes,
            num_of_add_files: self.num_of_add_files,
        };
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
        if self.num_removes > non_add_actions - 2 {
            return Err(DeltaError::log_failed_integrity(
                version,
                "Remove count exceeds available checkpoint actions",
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
        if root.location != writer.checkpoint_path()? {
            return Err(DeltaError::log_failed_integrity(
                version,
                "Checkpoint root does not match this writer",
            )
            .into());
        }
        if statistics.size_in_bytes != self.root.size {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "Checkpoint byte count does not match root file: statistics={}, root={}",
                    statistics.size_in_bytes, self.root.size,
                ),
            )
            .into());
        }
        Ok(WrittenCheckpointInfo {
            file_meta: root,
            last_checkpoint_stats: statistics,
            num_remove_files: self.num_removes as u64,
            num_sidecars: 0,
        })
    }
}

impl LastCheckpointHintStats {
    fn to_last_checkpoint_hint(
        &self,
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

fn checkpoint_schema_json(schema: &SchemaRef) -> KernelResult<Option<String>> {
    let json = serde_json::to_string(schema)?;
    Ok((json.encode_utf16().count() <= CHECKPOINT_SCHEMA_THRESHOLD).then_some(json))
}

fn checkpoint_result(
    written: PlanBuilder,
    num_actions: Expr,
    size_in_bytes: Expr,
) -> KernelResult<PlanBuilder> {
    written.project(
        Expr::struct_from([
            num_actions,
            size_in_bytes,
            col!(NUM_ADDS),
            Expr::struct_from([col!("location"), col!("size"), col!("last_modified")]),
            col!("protocol"),
            col!("metaData"),
            col!(NUM_PROTOCOLS),
            col!(NUM_METADATA),
            col!(NUM_REMOVES),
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
