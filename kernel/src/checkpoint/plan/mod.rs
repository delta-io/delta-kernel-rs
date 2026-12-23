//! Declarative checkpoint reconstruction and writing using shared metadata planning and replay.

use std::sync::Arc;
use std::time::Instant;

use url::Url;

use super::metrics::CheckpointMetrics;
use super::{CheckpointInfo, CheckpointWriter, LastCheckpointHintStats, WrittenCheckpointInfo};
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{MetadataPlanner, VERSION};
use crate::actions::{CHECKPOINT_METADATA_FIELD, CheckpointMetadata, Metadata, Protocol};
use crate::expressions::{Expression as Expr, Predicate, col, column_name, lit, null_lit};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::metrics::{
    CheckpointHintWriteMetrics, CheckpointWriteMetrics, DeclarativeCheckpointHintWriteOutcome,
    DeclarativeCheckpointWriteOutcome, DeclarativeCheckpointWriteReport, MetricContext, MetricId,
    emit_declarative_checkpoint_write_completed,
};
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{IoOperation, Operation, Plan, PlanBuilder, PlanExecutor, PlanExecutorExt};
use crate::scan::{PartitionValuesOptions, StatsOptions};
use crate::schema::{DataType, SchemaRef, ToSchema, schema_ref};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::table_properties::{
    ParquetCompressionCodec, ParquetDataPageFormat, parse_parquet_format_version,
};
use crate::{
    DeltaError, Engine, Error, FileMeta, FileMetaRaw, KernelError, KernelResult, Result,
    SnapshotRef, Version,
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
    /// Writes and validates a checkpoint, then atomically publishes its `_last_checkpoint` hint
    /// unless this writer's snapshot records a newer checkpoint.
    ///
    /// Uses the table's checkpoint statistics settings and partition schema.
    /// Writes a classic-named Parquet root, with Parquet sidecars for V2 tables. The executor
    /// chooses the sidecar file boundaries. Files are not overwritten.
    /// V2 defaults to Snappy compression and structured statistics. For tables with collations,
    /// explicitly disable structured checkpoint statistics to use this writer.
    /// A failure can leave completed files. If hint publication fails, the checkpoint remains.
    ///
    /// The returned snapshot retains the published hint. Inline checkpoints also cache their
    /// full schema. If a newer hint prevents publication, returns the original snapshot.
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
    pub fn write_declarative_checkpoint(&self, engine: &dyn Engine) -> Result<SnapshotRef> {
        let start = Instant::now();
        let mut report = self.declarative_checkpoint_write_report();
        tracing::Span::current().record("metric_context", tracing::field::debug(&report.ctx));
        let result = match engine.require_plan_executor() {
            Ok(executor) => {
                let executor = executor.as_ref();
                let metrics = CheckpointMetrics::disabled();
                match self.write_with_plan(engine, executor, &metrics, &mut report) {
                    Ok((info, schema)) => {
                        self.finish_snapshot_checkpoint(executor, &info, schema, &mut report, true)
                    }
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error.into()),
        };
        report.duration_ns = elapsed_ns(start);
        emit_declarative_checkpoint_write_completed(&report);
        result
    }

    pub(super) fn declarative_checkpoint_write_report(&self) -> DeclarativeCheckpointWriteReport {
        let metric_context = MetricContext {
            table_id: Some(self.snapshot.table_configuration().metadata().id().into()),
            table_path: Some(self.snapshot.table_root().as_str().into()),
            ..MetricContext::new(MetricId::new())
        };
        DeclarativeCheckpointWriteReport::new(
            metric_context,
            self.snapshot.version(),
            self.checkpoint_type(),
        )
    }

    #[tracing::instrument(
        name = "checkpoint.write_declarative",
        skip_all,
        fields(enable_call_frame, metric_context, version = self.snapshot.version()),
        err
    )]
    pub(super) fn write_plan_for_snapshot(
        &mut self,
        engine: &dyn Engine,
        executor: &dyn PlanExecutor,
        metrics: &CheckpointMetrics,
    ) -> Result<Option<WrittenCheckpointInfo>> {
        let start = Instant::now();
        let mut report = self.declarative_checkpoint_write_report();
        tracing::Span::current().record("metric_context", tracing::field::debug(&report.ctx));
        let written = self.write_with_plan(engine, executor, metrics, &mut report);
        match written {
            Ok((info, checkpoint_schema)) => {
                self.checkpoint_schema = Some(checkpoint_schema);
                self.write_report = Some(report);
                Ok(Some(info))
            }
            Err(error) => {
                report.duration_ns = elapsed_ns(start);
                emit_declarative_checkpoint_write_completed(&report);
                if report.outcome == DeclarativeCheckpointWriteOutcome::FileAlreadyExists
                    && let Error::Kernel(source) = &error
                    && let KernelError::FileAlreadyExists(path) = source.without_backtrace()
                    && (!self.with_sidecars || path == self.checkpoint_path()?.as_str())
                {
                    return Ok(None);
                }
                Err(error)
            }
        }
    }

    pub(super) fn finish_with_plan(
        mut self,
        executor: &dyn PlanExecutor,
        info: &WrittenCheckpointInfo,
        write_start: Instant,
    ) -> Result<SnapshotRef> {
        let mut report = self
            .write_report
            .take()
            .ok_or_else(|| KernelError::internal_error("Missing checkpoint write report"))?;
        let schema = self
            .checkpoint_schema
            .take()
            .ok_or_else(|| KernelError::internal_error("Missing checkpoint schema"))?;
        let result = self.finish_snapshot_checkpoint(executor, info, schema, &mut report, false);
        report.duration_ns = elapsed_ns(write_start);
        emit_declarative_checkpoint_write_completed(&report);
        result
    }

    fn finish_snapshot_checkpoint(
        &self,
        executor: &dyn PlanExecutor,
        info: &WrittenCheckpointInfo,
        schema: SchemaRef,
        report: &mut DeclarativeCheckpointWriteReport,
        standalone: bool,
    ) -> Result<SnapshotRef> {
        let snapshot = self.snapshot.with_written_checkpoint(
            info,
            self.checkpoint_type(),
            standalone && self.snapshot.skipped_new_checkpoints(),
        )?;
        let hint = self.write_checkpoint_hint(
            executor,
            &info.last_checkpoint_stats,
            schema.clone(),
            report,
        )?;
        let Some(hint) = hint else {
            return Ok(if standalone {
                self.snapshot.clone()
            } else {
                Arc::new(snapshot)
            });
        };
        if self.with_sidecars {
            return Ok(snapshot.with_new_checkpoint_hint(hint));
        }
        Ok(snapshot.with_new_checkpoint_info(CheckpointInfo {
            checkpoint_type: self.checkpoint_type(),
            leaf_checkpoint_schema: schema,
            sidecars: [].into(),
            size_in_bytes: info.file_meta.size,
            last_checkpoint: Box::new(hint),
        }))
    }

    fn write_with_plan(
        &self,
        engine: &dyn Engine,
        executor: &dyn PlanExecutor,
        metrics: &CheckpointMetrics,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<(WrittenCheckpointInfo, SchemaRef)> {
        if let Some(checkpoint) = self.snapshot.log_segment().listed.checkpoint_parts.first()
            && checkpoint.version == self.snapshot.version()
        {
            report.outcome = DeclarativeCheckpointWriteOutcome::FileAlreadyExists;
            return Err(
                KernelError::FileAlreadyExists(checkpoint.location.location.to_string()).into(),
            );
        }
        let planning_start = Instant::now();
        let planned = self.build_checkpoint_plan(engine, executor, report);
        report.planning.duration_ns = elapsed_ns(planning_start);
        let (plan, schema) = planned?;
        let result = Self::execute_checkpoint_plan(executor, plan, report)?;
        report.outcome = DeclarativeCheckpointWriteOutcome::ValidationError;
        metrics.record_plan_output(
            result.statistics.size_in_bytes,
            result.num_sidecars.unwrap_or_default(),
        );
        Ok((result.validate(self)?, schema))
    }

    fn build_checkpoint_plan(
        &self,
        engine: &dyn Engine,
        executor: &dyn PlanExecutor,
        report: &mut DeclarativeCheckpointWriteReport,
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
        let predecessor = self.get_or_load_checkpoint_info(engine, Some(executor), report)?;
        let (result, schema) = if self.with_sidecars {
            self.sidecar_checkpoint_plan(predecessor, report)?
        } else {
            self.single_part_checkpoint_plan(predecessor, report)?
        };
        let plan = result.build()?;
        report.planning.num_plan_nodes = plan.nodes.len() as u64;
        Ok((plan, schema))
    }

    fn single_part_checkpoint_plan(
        &self,
        predecessor: Option<Arc<CheckpointInfo>>,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<(PlanBuilder, SchemaRef)> {
        let actions = self.log_replay_plan_for(ActionSet::ALL, predecessor, report)?;
        let actions = if self.schema_context.is_v2 {
            self.with_checkpoint_metadata(actions)?
        } else {
            actions
        };
        let schema = actions.schema().clone();
        let stats = root_aggregates().into_iter().chain(file_aggregates());
        let mut write =
            WriteParquet::new(schema.clone(), self.checkpoint_path()?).with_stats_agg(stats);
        if self.schema_context.is_v2 {
            let (codec, page) = self.parquet_options()?;
            write = write
                .with_compression_codec(codec)
                .with_data_page_format(page);
        }
        let root = PlanBuilder::write_parquet([actions], write)?;
        let result = checkpoint_result(
            root,
            col!(NUM_ACTIONS),
            col!("size"),
            null_lit(DataType::LONG),
        )?;
        Ok((result, schema))
    }

    fn execute_checkpoint_plan(
        executor: &dyn PlanExecutor,
        plan: Plan,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<CheckpointResult> {
        report.outcome = DeclarativeCheckpointWriteOutcome::ExecutionError;
        let execution_start = Instant::now();
        let result = executor.execute_plan_into(plan);
        report.execution_duration_ns = elapsed_ns(execution_start);
        if let Err(error) = &result
            && matches!(error.without_backtrace(), KernelError::FileAlreadyExists(_))
        {
            report.outcome = DeclarativeCheckpointWriteOutcome::FileAlreadyExists;
        }
        result
    }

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
        let hint_start = Instant::now();
        let published =
            self.publish_checkpoint_hint(executor, statistics, checkpoint_schema, &mut metrics);
        metrics.duration_ns = elapsed_ns(hint_start);
        let hint = match &published {
            Ok(None) => DeclarativeCheckpointHintWriteOutcome::SkippedNewer(metrics),
            Ok(Some(_)) => DeclarativeCheckpointHintWriteOutcome::Written(metrics),
            Err(_) => DeclarativeCheckpointHintWriteOutcome::Failed(metrics),
        };
        report.outcome = DeclarativeCheckpointWriteOutcome::CheckpointWritten { output, hint };
        published
    }

    /// Publishes the hint unless this snapshot records a newer checkpoint.
    fn publish_checkpoint_hint(
        &self,
        executor: &dyn PlanExecutor,
        statistics: &LastCheckpointHintStats,
        checkpoint_schema: SchemaRef,
        metrics: &mut CheckpointHintWriteMetrics,
    ) -> Result<Option<LastCheckpointHint>> {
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
            )))?
            .into_unit()?;
        Ok(Some(hint))
    }

    pub(super) fn get_or_load_checkpoint_info(
        &self,
        engine: &dyn Engine,
        executor: Option<&dyn PlanExecutor>,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<Option<Arc<CheckpointInfo>>> {
        self.snapshot
            .checkpoint_info_for_plan(engine, executor)
            .map(|resolved| {
                report.planning.input_checkpoint = Some(resolved.metrics);
                resolved.result
            })
            .transpose()
    }

    pub(super) fn log_replay_plan_for(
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

    fn write_struct_stats(&self) -> bool {
        self.table_properties()
            .checkpoint_write_stats_as_struct
            .unwrap_or(self.schema_context.is_v2)
    }

    fn parquet_options(&self) -> KernelResult<(ParquetCompressionCodec, ParquetDataPageFormat)> {
        let props = self.snapshot.table_properties();
        let page_format = match props.parquet_format_version.as_deref() {
            None => ParquetDataPageFormat::DataPageV1,
            Some(version) => parse_parquet_format_version(version).ok_or_else(|| {
                KernelError::unsupported(format!("Unsupported Parquet format version {version}"))
            })?,
        };
        let codec = props
            .parquet_compression_codec
            .unwrap_or(ParquetCompressionCodec::Snappy);
        Ok((codec, page_format))
    }

    fn with_checkpoint_metadata(&self, actions: PlanBuilder) -> KernelResult<PlanBuilder> {
        let schema = actions
            .schema()
            .add([CHECKPOINT_METADATA_FIELD.clone()])?
            .into();
        let metadata = PlanBuilder::values(
            schema_ref! { (&CHECKPOINT_METADATA_FIELD) },
            vec![vec![CheckpointMetadata::new(self.version, None).into()]],
        )?;
        PlanBuilder::union_all([
            align_schema(actions, &schema)?,
            align_schema(metadata, &schema)?,
        ])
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
    num_sidecars: Option<i64>,
}

impl CheckpointResult {
    fn validate(self, writer: &CheckpointWriter) -> Result<WrittenCheckpointInfo> {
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
        if root.location != expected_root {
            return Err(DeltaError::log_failed_integrity(
                version,
                "Checkpoint root does not match this writer",
            )
            .into());
        }
        let num_sidecars = self.num_sidecars.unwrap_or_default();
        if self.num_sidecars.is_some() {
            let files = self.num_removes + statistics.num_of_add_files;
            let available = non_add_actions - self.num_removes - 2;
            if !(i64::from(files > 0)..=files.min(available)).contains(&num_sidecars) {
                return Err(DeltaError::log_failed_integrity(
                    version,
                    "Invalid checkpoint sidecar count",
                )
                .into());
            }
        }
        if (num_sidecars == 0 && statistics.size_in_bytes != self.root.size)
            || (num_sidecars > 0 && statistics.size_in_bytes <= self.root.size)
        {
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
                "Checkpoint Add count does not match the CRC",
            )
            .into());
        }
        Ok(WrittenCheckpointInfo {
            file_meta: root,
            last_checkpoint_stats: LastCheckpointHintStats {
                num_actions: statistics.num_actions,
                size_in_bytes: statistics.size_in_bytes,
                num_of_add_files: statistics.num_of_add_files,
            },
            num_remove_files: self.num_removes as u64,
            num_sidecars: num_sidecars as u64,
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

fn align_schema(input: PlanBuilder, schema: &SchemaRef) -> KernelResult<PlanBuilder> {
    let expr = Expr::struct_from(schema.fields().map(|field| {
        if input.schema().contains(field.name()) {
            Expr::column([field.name()])
        } else {
            null_lit(field.data_type().clone())
        }
    }));
    input.project(expr, schema.clone())
}

fn checkpoint_result(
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
