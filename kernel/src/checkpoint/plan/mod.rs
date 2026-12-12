//! Declarative checkpoint reconstruction and writing using shared metadata planning and replay.

use std::time::Instant;

use url::Url;

use super::{
    CheckpointWriter, LastCheckpointHintStats, SelectedCheckpointType, WrittenCheckpointInfo,
};
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{MetadataPlanner, VERSION};
use crate::actions::{DomainMetadata, Metadata, Protocol};
use crate::clustering::{CLUSTERING_DOMAIN_NAME, parse_clustering_columns};
use crate::expressions::{Expression as Expr, Predicate, TryFromStructRows, col, column_name, lit};
use crate::last_checkpoint_hint::{LastCheckpointHint, LastCheckpointV2};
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
use crate::table_features::TableFeature;
use crate::{
    DeltaError, Engine, FileMeta, FileMetaRaw, KernelError, KernelResult, Result, Snapshot, Version,
};

// Maximum allowed checkpoint schema size in UTF-16 code units.
const CHECKPOINT_SCHEMA_THRESHOLD: usize = 20_000;

const NUM_ACTIONS: &str = "numActions";
const NUM_ADDS: &str = "numOfAddFiles";
const NUM_PROTOCOLS: &str = "numProtocols";
const NUM_METADATA: &str = "numMetadata";
const NUM_REMOVES: &str = "numRemoves";

mod v2;
use v2::V2CheckpointRows;

impl CheckpointWriter {
    /// Writes and validates a checkpoint, then atomically publishes its `_last_checkpoint` hint
    /// unless this writer's snapshot records a newer checkpoint.
    ///
    /// Uses the table's checkpoint statistics settings and partition schema.
    /// Writes a UUID JSON root with Parquet sidecars for V2 tables and a classic Parquet root
    /// otherwise. The executor chooses the sidecar file boundaries. Files are not overwritten.
    /// A failure can leave completed files; if hint publication fails, the checkpoint remains.
    ///
    /// Emits exactly one [`crate::metrics::MetricEvent::DeclarativeCheckpointWriteCompleted`] for
    /// every outcome, with stage timings, validated output and hint outcome, including partial
    /// state on errors.
    pub fn write_declarative_checkpoint(&self, engine: &dyn Engine) -> Result<()> {
        self.write_declarative_checkpoint_with_layout(engine, true, true)?;
        Ok(())
    }

    pub(super) fn declarative_clustering_columns(
        snapshot: &Snapshot,
        engine: &dyn Engine,
    ) -> KernelResult<Option<Vec<crate::expressions::ColumnName>>> {
        if !snapshot
            .table_configuration()
            .protocol()
            .has_table_feature(&TableFeature::ClusteredTable)
        {
            return Ok(None);
        }
        let mut planner = MetadataPlanner::new(
            snapshot.log_segment(),
            ActionSet {
                domain_metadata: true,
                ..Default::default()
            },
            false,
        )
        .with_checkpoint_info(snapshot.checkpoint_info(engine)?);
        let schema = DomainMetadata::schema_ref();
        let plan = planner
            .replay()?
            .filter(Predicate::and(
                col!("domainMetadata.domain").eq(lit(CLUSTERING_DOMAIN_NAME)),
                col!("domainMetadata.removed").eq(lit(false)),
            ))?
            .project(
                Expr::struct_from(
                    schema
                        .fields()
                        .map(|field| Expr::column(["domainMetadata", field.name()])),
                ),
                schema.clone(),
            )?
            .build()?;
        let domain: Option<DomainMetadata> =
            engine.require_plan_executor()?.execute_plan_into(plan)?;
        domain
            .map(|domain| parse_clustering_columns(domain.configuration()))
            .transpose()
    }

    #[tracing::instrument(
        name = "checkpoint.write_declarative",
        skip_all,
        fields(enable_call_frame, metric_context, version = self.snapshot.version()),
        err
    )]
    pub(crate) fn write_declarative_checkpoint_with_layout(
        &self,
        engine: &dyn Engine,
        with_sidecars: bool,
        json_root: bool,
    ) -> Result<WrittenCheckpointInfo> {
        self.with_declarative_checkpoint_write_report(|report| {
            let executor = engine.require_plan_executor()?;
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
            let sidecars = self.schema_context.is_v2 && with_sidecars;
            let json_root = sidecars && json_root;
            let path = if json_root {
                self.v2_json_root_path()?
            } else {
                self.checkpoint_path()?
            };
            let (plan, checkpoint_schema) =
                self.checkpoint_plan(engine, &path, sidecars, json_root, report)?;
            let (result, v2_checkpoint) = if json_root {
                let rows: V2CheckpointRows =
                    Self::execute_checkpoint_plan(executor.as_ref(), plan, report)?;
                report.outcome = DeclarativeCheckpointWriteOutcome::ValidationError;
                rows.into_checkpoint(&path, self.version)?
            } else {
                (
                    Self::execute_checkpoint_plan(executor.as_ref(), plan, report)?,
                    None,
                )
            };
            report.outcome = DeclarativeCheckpointWriteOutcome::ValidationError;
            let num_removes = u64::try_from(result.num_removes)
                .map_err(|_| KernelError::generic("Invalid checkpoint Remove count"))?;
            let sidecar_stats = result.sidecar_stats;
            let version = self.snapshot.version();
            let (file_meta, mut statistics) = result.validate(version, &path)?;
            let num_sidecars = if sidecars {
                statistics.include_sidecars(sidecar_stats.ok_or_else(|| {
                    KernelError::generic("Missing checkpoint sidecar statistics")
                })?)?
            } else {
                0
            };
            if self.schema_context.is_v2
                && let Some(stats) = self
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
            self.write_checkpoint_hint(
                executor.as_ref(),
                &statistics,
                checkpoint_schema,
                v2_checkpoint,
                report,
            )?;
            Ok(WrittenCheckpointInfo {
                file_meta,
                last_checkpoint_stats: LastCheckpointHintStats {
                    num_actions: statistics.num_actions,
                    size_in_bytes: statistics.size_in_bytes,
                    num_of_add_files: statistics.num_of_add_files,
                },
                num_remove_files: num_removes,
                num_sidecars: num_sidecars as u64,
            })
        })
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
        if self.schema_context.is_v2 {
            return Err(KernelError::unsupported(
                "This plan requires a V1 checkpoint writer",
            ));
        }
        let mut report = DeclarativeCheckpointWriteReport::new(
            MetricContext::new(MetricId::new()),
            self.snapshot.version(),
            SelectedCheckpointType::V1,
        );
        self.checkpoint_actions(engine, &mut report)?.build()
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
            if self.schema_context.is_v2 {
                SelectedCheckpointType::V2
            } else {
                SelectedCheckpointType::V1
            },
        );
        let result = write(&mut report);
        report.duration_ns = elapsed_ns(start);
        emit_declarative_checkpoint_write_completed(&report);
        result
    }

    fn checkpoint_plan(
        &self,
        engine: &dyn Engine,
        path: &Url,
        sidecars: bool,
        json_root: bool,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<(Plan, Option<SchemaRef>)> {
        let stage = Instant::now();
        let result = (|| {
            let actions = self.checkpoint_actions(engine, report)?;
            let (written, checkpoint_schema, manifest) = if sidecars {
                self.write_v2_with_sidecars(actions, path.clone(), json_root)?
            } else {
                let actions = if self.schema_context.is_v2 {
                    self.with_checkpoint_metadata(actions)?
                } else {
                    actions
                };
                let schema = actions.schema().clone();
                let mut write = WriteParquet::new(schema.clone(), path.clone())
                    .with_stats_agg(checkpoint_aggregates());
                if self.schema_context.is_v2 {
                    let (codec, page) = self.v2_parquet_options()?;
                    write = write
                        .with_compression_codec(codec)
                        .with_data_page_format(page);
                }
                (
                    PlanBuilder::write_parquet([actions], write)?,
                    Some(schema),
                    None,
                )
            };
            let sidecar_stats = if sidecars {
                Expr::struct_from([col!("sidecarCount"), col!("sidecarBytes")])
            } else {
                crate::expressions::null_lit(SidecarStatistics::schema_ref().clone())
            };
            let result = written.clone().project(
                Expr::struct_from([
                    Expr::struct_from([col!(NUM_ACTIONS), col!("size"), col!(NUM_ADDS)]),
                    Expr::struct_from([col!("location"), col!("size"), col!("last_modified")]),
                    col!("protocol"),
                    col!("metaData"),
                    col!(NUM_PROTOCOLS),
                    col!(NUM_METADATA),
                    col!(NUM_REMOVES),
                    sidecar_stats,
                ]),
                CheckpointResult::schema_ref().clone(),
            )?;
            let plan = match manifest {
                Some(manifest) => v2::hint_result(manifest, written, result)?,
                None => result,
            }
            .build()?;
            report.planning.num_plan_nodes = plan.nodes.len() as u64;
            Ok((plan, checkpoint_schema))
        })();
        report.planning.duration_ns = elapsed_ns(stage);
        result
    }

    fn execute_checkpoint_plan<T: TryFromStructRows>(
        executor: &dyn PlanExecutor,
        plan: Plan,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<T> {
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
        statistics: &CheckpointStatistics,
        checkpoint_schema: Option<SchemaRef>,
        v2_checkpoint: Option<LastCheckpointV2>,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<()> {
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
                return Ok(true);
            }
            let mut hint =
                statistics.to_last_checkpoint_hint(self.snapshot.version(), checkpoint_schema)?;
            hint.v2_checkpoint = v2_checkpoint;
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
            Ok(false)
        })();
        metrics.duration_ns = elapsed_ns(stage);
        let hint = match &published {
            Ok(true) => DeclarativeCheckpointHintWriteOutcome::SkippedNewer(metrics),
            Ok(false) => DeclarativeCheckpointHintWriteOutcome::Written(metrics),
            Err(_) => DeclarativeCheckpointHintWriteOutcome::Failed(metrics),
        };
        report.outcome = DeclarativeCheckpointWriteOutcome::CheckpointWritten { output, hint };
        published.map(|_| ())
    }

    fn checkpoint_actions(
        &self,
        engine: &dyn Engine,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<PlanBuilder> {
        if self.schema_context.is_v2
            && self.declarative_struct_stats()
            && self.snapshot.table_configuration().has_collations_feature()
        {
            return Err(KernelError::unsupported(
                "Structured V2 checkpoint statistics are not supported for tables with collations",
            ));
        }
        let checkpoint_info =
            if let Some(resolved) = self.snapshot.checkpoint_info_with_metrics(engine) {
                report.planning.input_checkpoint = Some(resolved.metrics);
                Some(resolved.result?)
            } else {
                None
            };
        let mut planner = self
            .metadata_planner(ActionSet::ALL)?
            .with_checkpoint_info(checkpoint_info);
        let result = planner.replay();
        let metrics = planner.report();
        report.planning.total_json_bytes = metrics.total_json_bytes;
        report.planning.total_parquet_bytes = metrics.total_parquet_bytes;
        report.planning.commit_start_version = metrics.commit_start_version;
        report.planning.commit_end_version = metrics.commit_end_version;
        result?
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
        let structured = self.declarative_struct_stats();
        // TODO(#4276): Support Z85-encoded VARIANT bounds in synthesized JSON stats.
        let stats = StatsOptions {
            synthesize_json: context.stats_config.write_stats_as_json,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max: true,
            ..if structured {
                StatsOptions::all_struct()
            } else {
                StatsOptions::none()
            }
        };
        let output_stats_schema = structured.then(|| context.stats_schema.clone());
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
                        parsed_struct: structured,
                        ..Default::default()
                    },
                    context.partition_schema.clone().filter(|_| structured),
                ),
        )
    }

    fn declarative_struct_stats(&self) -> bool {
        self.snapshot
            .table_properties()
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
    sidecar_stats: Option<SidecarStatistics>,
}

#[derive(Clone, Copy, delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
struct SidecarStatistics {
    count: i64,
    size: i64,
}

impl CheckpointResult {
    fn validate(
        self,
        version: Version,
        expected_root: &Url,
    ) -> Result<(FileMeta, CheckpointStatistics)> {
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
                &format!(
                    "Checkpoint byte count does not match root file: statistics={}, root={}",
                    statistics.size_in_bytes, self.root.size,
                ),
            )
            .into());
        }
        Ok((root, statistics))
    }
}

impl CheckpointStatistics {
    fn include_sidecars(
        &mut self,
        SidecarStatistics { count, size }: SidecarStatistics,
    ) -> KernelResult<i64> {
        self.num_actions = self
            .num_actions
            .checked_add(count)
            .filter(|_| count > 0)
            .ok_or_else(|| KernelError::generic("Invalid checkpoint sidecar count"))?;
        self.size_in_bytes = self
            .size_in_bytes
            .checked_add(size)
            .filter(|_| size > 0)
            .ok_or_else(|| KernelError::generic("Invalid checkpoint sidecar size"))?;
        Ok(count)
    }

    fn to_last_checkpoint_hint(
        &self,
        version: Version,
        checkpoint_schema: Option<SchemaRef>,
    ) -> KernelResult<LastCheckpointHint> {
        let checkpoint_schema = match checkpoint_schema {
            Some(schema)
                if serde_json::to_string(&schema)?.encode_utf16().count()
                    <= CHECKPOINT_SCHEMA_THRESHOLD =>
            {
                Some(schema)
            }
            _ => None,
        };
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

fn checkpoint_aggregates() -> [StatsAgg; 7] {
    [
        StatsAgg::new(NUM_ACTIONS, Agg::count_star()),
        StatsAgg::new(NUM_ADDS, Agg::count(column_name!("add"))),
        StatsAgg::new("protocol", Agg::first_non_null(column_name!("protocol"))),
        StatsAgg::new("metaData", Agg::first_non_null(column_name!("metaData"))),
        StatsAgg::new(NUM_PROTOCOLS, Agg::count(column_name!("protocol"))),
        StatsAgg::new(NUM_METADATA, Agg::count(column_name!("metaData"))),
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
