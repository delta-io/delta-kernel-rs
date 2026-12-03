//! Checkpoint reconstruction using shared metadata planning and action replay.

use super::metrics::CheckpointMetrics;
use super::{CheckpointWriter, LastCheckpointHintStats, V2CheckpointConfig, verify_written_file};
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{CheckpointSource, MetadataPlanner, VERSION};
use crate::actions::{
    CHECKPOINT_METADATA_FIELD, CHECKPOINT_METADATA_NAME, CheckpointMetadata, DomainMetadata,
    Metadata, Protocol,
};
use crate::clustering::{CLUSTERING_DOMAIN_NAME, parse_clustering_columns};
use crate::crc::DomainMetadataState;
use crate::expressions::{
    ColumnName, Expression as Expr, Predicate, Scalar, TryFromStructRows, col, column_name, lit,
    null_lit,
};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{IoOperation, Operation, Plan, PlanBuilder, PlanExecutorExt, PlanResult};
use crate::scan::{PartitionValuesOptions, StatsOptions};
use crate::schema::{SchemaRef, ToSchema};
use crate::snapshot::SnapshotRef;
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::table_features::TableFeature;
use crate::{DeltaError, Engine, FileMeta, KernelError, KernelResult, Result};

// Reference implementation default, measured in UTF-16 code units.
const CHECKPOINT_SCHEMA_THRESHOLD: usize = 20_000;

const NUM_ACTIONS: &str = "numActions";
const NUM_ADDS: &str = "numOfAddFiles";
const NUM_PROTOCOLS: &str = "numProtocols";
const NUM_METADATA: &str = "numMetadata";
const NUM_CHECKPOINT_METADATA: &str = "numCheckpointMetadata";

/// An executable V1 or inline V2 checkpoint write, including `_last_checkpoint` publication.
///
/// Construct with [`CheckpointWriter::declarative_checkpoint_plan`] and run with [`Self::execute`].
pub struct CheckpointPlan<'a> {
    writer: &'a CheckpointWriter,
    plan: Plan,
    checkpoint_schema: SchemaRef,
}

impl CheckpointPlan<'_> {
    /// Writes and validates the checkpoint, then atomically publishes its hint unless the
    /// writer's snapshot records a newer checkpoint.
    ///
    /// An existing checkpoint file causes an error and is never overwritten. If hint publication
    /// fails, the completed checkpoint file remains in storage. The executor must provide atomic
    /// byte writes for hint publication.
    pub fn execute(self, engine: &dyn Engine) -> Result<()> {
        let executor = engine.require_plan_executor()?;
        let result = executor.execute_plan(self.plan)?;
        let (root, bytes) = self
            .writer
            .checkpoint_hint_from_result(result, self.checkpoint_schema)?;
        verify_written_file(
            engine,
            &root.location,
            root.size,
            &CheckpointMetrics::disabled(),
        )?;
        if self
            .writer
            .snapshot
            .log_segment()
            .last_checkpoint_version()
            .is_some_and(|version| version > self.writer.snapshot.version())
        {
            return Ok(());
        }
        executor
            .execute_op(Operation::IoOperation(IoOperation::write_bytes(
                LastCheckpointHint::path(&self.writer.snapshot.log_segment().log_root)?,
                bytes.into(),
                true,
            )))?
            .into_unit()?;
        Ok(())
    }
}

impl CheckpointWriter {
    /// Plans a V1 or inline V2 checkpoint write and its `_last_checkpoint` publication.
    ///
    /// Execute the returned [`CheckpointPlan`] once. Statistics and parsed partition values follow
    /// this writer's configuration. Table features select V1 or inline V2 content.
    pub fn declarative_checkpoint_plan(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<CheckpointPlan<'_>> {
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
        Ok(CheckpointPlan {
            writer: self,
            plan,
            checkpoint_schema,
        })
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
            .replay()?
            .filter(file_retention_predicate(
                self.deleted_file_retention_timestamp()?,
            ))?
            .project_patch(checkpoint_file_projection)?
            .build()?;
        let non_content = MetadataPlanner::new(
            self.snapshot.log_segment(),
            ActionSet {
                live_adds: false,
                include_tombstones: false,
                ..ActionSet::ALL
            },
            false,
        )
        .replay()?
        .filter(non_content_retention_predicate(
            self.get_transaction_expiration_timestamp()?,
        ))?
        .project_patch(|patch| patch.drop(VERSION))?
        .build()?;
        Ok((content, non_content))
    }

    /// Prepares checkpoint schemas, querying missing clustering metadata through the plan executor.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn try_new_declarative(
        snapshot: SnapshotRef,
        engine: &dyn Engine,
    ) -> crate::Result<Self> {
        Self::validate_checkpoint_snapshot(&snapshot)?;
        let physical_clustering_columns = declarative_clustering_columns(&snapshot, engine)?;
        let schema_context = Self::checkpoint_schema_context_with_clustering_columns(
            &snapshot,
            physical_clustering_columns.as_deref(),
        )?;
        Ok(Self::from_schema_context(snapshot, schema_context)?)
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

    fn checkpoint_hint_from_result(
        &self,
        result: PlanResult,
        checkpoint_schema: SchemaRef,
    ) -> Result<(FileMeta, Vec<u8>)> {
        let rows = CheckpointResult::collect_batches(result.into_data()?)?;
        let _ = (rows.protocol, rows.meta_data);
        if rows.num_protocols != 1 || rows.num_metadata != 1 {
            return Err(DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Expected one protocol and metadata action",
            )
            .into());
        }
        if rows.num_checkpoint_metadata != i64::from(self.schema_context.is_v2)
            || rows.checkpoint_metadata.is_some() != self.schema_context.is_v2
            || rows
                .checkpoint_metadata
                .as_ref()
                .is_some_and(|metadata| metadata.version != self.version)
        {
            return Err(DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Checkpoint metadata does not match this writer",
            )
            .into());
        }
        let root = FileMeta::new(
            url::Url::parse(&rows.root.location).map_err(KernelError::from)?,
            rows.root.last_modified,
            rows.root.size.try_into().map_err(|_| {
                DeltaError::log_failed_integrity(self.snapshot.version(), "Negative root size")
            })?,
        );
        let bytes = self.serialize_checkpoint_hint(&rows.statistics, &root, checkpoint_schema)?;
        Ok((root, bytes))
    }

    fn serialize_checkpoint_hint(
        &self,
        stats: &LastCheckpointHintStats,
        root_file: &FileMeta,
        checkpoint_schema: SchemaRef,
    ) -> Result<Vec<u8>> {
        stats.validate(self.snapshot.version())?;
        let min_non_adds = if self.schema_context.is_v2 { 3 } else { 2 };
        if stats.num_actions - stats.num_of_add_files < min_non_adds {
            return Err(DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Invalid checkpoint statistics",
            )
            .into());
        }
        if root_file.location != self.checkpoint_path()? {
            return Err(DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Checkpoint root does not match this writer",
            )
            .into());
        }
        let root_size = i64::try_from(root_file.size).map_err(|_| {
            DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Checkpoint root size exceeds i64",
            )
        })?;
        let has_sidecars = self.schema_context.is_v2
            && matches!(
                &self.v2_checkpoint_config,
                V2CheckpointConfig::WithSidecar { .. }
            );
        if stats.size_in_bytes < root_size || (!has_sidecars && stats.size_in_bytes != root_size) {
            return Err(DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Checkpoint byte count does not match root file",
            )
            .into());
        }
        let schema_json = serde_json::to_string(&checkpoint_schema).map_err(KernelError::from)?;
        let checkpoint_schema = (schema_json.encode_utf16().count() <= CHECKPOINT_SCHEMA_THRESHOLD)
            .then_some(checkpoint_schema);
        let hint = LastCheckpointHint {
            version: self.snapshot.version(),
            size: stats.num_actions,
            parts: None,
            size_in_bytes: Some(stats.size_in_bytes),
            num_of_add_files: Some(stats.num_of_add_files),
            checkpoint_schema,
            checksum: None,
            tags: None,
            v2_checkpoint: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_type: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            amt_checkpoint: None,
        };
        Ok(serde_json::to_vec(&hint).map_err(KernelError::from)?)
    }

    fn checkpoint_actions(&self, engine: &dyn Engine) -> KernelResult<PlanBuilder> {
        let actions = self
            .metadata_planner(ActionSet::ALL)?
            .with_checkpoint_source(CheckpointSource::resolve(
                self.snapshot.log_segment(),
                engine,
            )?)
            .replay()?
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
struct CheckpointRoot {
    location: String,
    size: i64,
    last_modified: i64,
}

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
struct CheckpointResult {
    statistics: LastCheckpointHintStats,
    root: CheckpointRoot,
    protocol: Protocol,
    meta_data: Metadata,
    num_protocols: i64,
    num_metadata: i64,
    checkpoint_metadata: Option<CheckpointMetadata>,
    num_checkpoint_metadata: i64,
}

fn declarative_clustering_columns(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
) -> KernelResult<Option<Vec<ColumnName>>> {
    if !snapshot
        .table_configuration()
        .protocol()
        .has_table_feature(&TableFeature::ClusteredTable)
    {
        return Ok(None);
    }
    if let Some(crc) = snapshot.crc_at_version() {
        let (domains, complete) = match &crc.domain_metadata_state {
            DomainMetadataState::Complete(domains) => (domains, true),
            DomainMetadataState::Partial(domains) => (domains, false),
        };
        let domain = domains.get(CLUSTERING_DOMAIN_NAME);
        if complete || domain.is_some() {
            return domain
                .filter(|domain| !domain.is_removed())
                .map(|domain| parse_clustering_columns(domain.configuration()))
                .transpose();
        }
    }
    let plan = MetadataPlanner::new(
        snapshot.log_segment(),
        ActionSet {
            domain_metadata: true,
            ..Default::default()
        },
        false,
    )
    .replay()?
    .filter(col!("domainMetadata.domain").eq(lit(CLUSTERING_DOMAIN_NAME)))?
    .project(col!("domainMetadata"), DomainMetadata::schema_ref().clone())?
    .build()?;
    let domain: Option<DomainMetadata> = engine.require_plan_executor()?.execute_plan_into(plan)?;
    domain
        .filter(|domain| !domain.is_removed())
        .map(|domain| parse_clustering_columns(domain.configuration()))
        .transpose()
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
