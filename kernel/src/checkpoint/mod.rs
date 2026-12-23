//! Checkpoint format types and APIs for **customized** Delta checkpoint writes, where the
//! caller drives the write themselves. The entry point is [`Snapshot::create_checkpoint_writer`].
//! [`SelectedCheckpointType`] describes selected checkpoints and requested writes by V1/V2 format,
//! independently of the checkpoint write policy.
//!
//! If you want an all-in-one API that handles writing the checkpoint, use
//! [`Snapshot::checkpoint`] instead.
//!
//! ## Checkpoint Types and Selection Logic
//! This API supports two checkpoint types, selected based on table features:
//!
//! | Table Feature    | Resulting Checkpoint Type                   | Description                                                                                                             |
//! |------------------|---------------------------------------------|-------------------------------------------------------------------------------------------------------------------------|
//! | No v2Checkpoints | Single-file Classic-named V1                | Follows V1 specification without [`CheckpointMetadata`] action                                                          |
//! | v2Checkpoints    | Classic-named V2 (with or without sidecars) | Follows V2 specification with [`CheckpointMetadata`] action while maintaining backward compatibility via classic naming |
//!
//! For more information on the V1/V2 specifications, see the following protocol section:
//! <https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoint-specs>
//!
//! ## Architecture
//!
//! - [`CheckpointWriter`] - Core component that manages the checkpoint creation workflow
//! - [`ActionReconciliationIterator`] - Iterator over the checkpoint data to be written
//!
//! ## Usage
//!
//! The following steps outline the process of creating a checkpoint:
//!
//! 1. Create a [`CheckpointWriter`] using [`Snapshot::create_checkpoint_writer`]
//! 2. Get the checkpoint path from [`CheckpointWriter::checkpoint_path`]
//! 3. Get the checkpoint data from [`CheckpointWriter::checkpoint_data`]
//! 4. Write the data to the path in object storage (engine-specific)
//! 5. Collect metadata ([`FileMeta`]) from the write operation
//! 6. Build a [`LastCheckpointHintStats`] from the exhausted iterator state
//! 7. Pass the [`LastCheckpointHintStats`] to [`CheckpointWriter::finalize`]
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use delta_kernel::ActionReconciliationIterator;
//! # use delta_kernel::checkpoint::CheckpointWriter;
//! # use delta_kernel::Engine;
//! # use delta_kernel::Snapshot;
//! # use delta_kernel::SnapshotRef;
//! # use delta_kernel::KernelResult;
//! # use delta_kernel::KernelError;
//! # use delta_kernel::FileMeta;
//! # use url::Url;
//! fn write_checkpoint_file(
//!     path: Url,
//!     data: ActionReconciliationIterator,
//! ) -> KernelResult<FileMeta> {
//!     todo!() /* engine-specific logic to write data to object storage*/
//! }
//!
//! let engine: &dyn Engine = todo!(); /* create engine instance */
//!
//! // Create a snapshot for the table at the version you want to checkpoint
//! let url = delta_kernel::try_parse_uri("./tests/data/app-txn-no-checkpoint")?;
//! let snapshot = Snapshot::builder_for(url).build(engine)?;
//!
//! // Create a checkpoint writer from the snapshot
//! let writer = snapshot.create_checkpoint_writer(engine)?;
//!
//! // Get the checkpoint path and data
//! let checkpoint_path = writer.checkpoint_path()?;
//! let checkpoint_data = writer.checkpoint_data(engine)?;
//!
//! // Get the iterator state before consuming the data
//! let state = checkpoint_data.state();
//!
//! // Write the checkpoint data to the object store and collect metadata
//! // The write function consumes the iterator, dropping its Arc reference to the state.
//! let metadata: FileMeta = write_checkpoint_file(checkpoint_path, checkpoint_data)?;
//! /* IMPORTANT: All data must be written before finalizing the checkpoint */
//!
//! // Build the [`LastCheckpointHintStats`] from the exhausted iterator state
//! let state = std::sync::Arc::into_inner(state)
//!     .ok_or(KernelError::internal_error("checkpoint state Arc still has other references"))?;
//! let last_checkpoint_stats =
//!     delta_kernel::checkpoint::LastCheckpointHintStats::from_reconciliation_state(
//!         state,
//!         metadata.size,
//!         0, /* num_sidecars */
//!     )?;
//!
//! // Finalize the checkpoint by passing the stats
//! writer.finalize(engine, &last_checkpoint_stats)?;
//!
//! # Ok::<_, delta_kernel::Error>(())
//! ```
//!
//! ## Warning
//! Multi-part (V1) checkpoints are DEPRECATED and UNSAFE.
//!
//! [`CheckpointMetadata`]: crate::actions::CheckpointMetadata
//! [`FileMeta`]: crate::FileMeta
//! [`LastCheckpointHint`]: crate::last_checkpoint_hint::LastCheckpointHint
//! [`Snapshot::checkpoint`]: crate::Snapshot::checkpoint
//! [`Snapshot::create_checkpoint_writer`]: crate::Snapshot::create_checkpoint_writer
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use itertools::Itertools;
use tracing::info;
use url::Url;

use crate::action_reconciliation::file_metadata::{
    StatsTransformConfig, build_checkpoint_read_schema, build_checkpoint_transform,
};
use crate::action_reconciliation::log_replay::{
    ActionReconciliationBatch, ActionReconciliationProcessor,
};
use crate::action_reconciliation::{
    ActionReconciliationIterator, ActionReconciliationIteratorState, RetentionCalculator,
};
use crate::actions::{
    ADD_FIELD, CHECKPOINT_METADATA_FIELD, CHECKPOINT_METADATA_NAME, CHECKPOINT_NUM_ADD_FILES_TAG,
    CheckpointMetadata, DOMAIN_METADATA_FIELD, METADATA_FIELD, PROTOCOL_FIELD, REMOVE_FIELD,
    SET_TRANSACTION_FIELD, SIDECAR_FIELD, SIDECAR_FILE_SCHEMA_TAG, SIDECAR_NUM_ACTIONS_TAG,
    SIDECAR_SIZE_IN_BYTES_TAG,
};
use crate::engine_data::FilteredEngineData;
use crate::expressions::{Scalar, StructData};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::log_replay::{ActionsBatch, HasSelectionVector};
use crate::path::{self, ParsedLogPath};
use crate::schema::{SchemaRef, StructField, lazy_schema_ref, schema_ref};
use crate::snapshot::SnapshotRef;
use crate::table_configuration::TableConfiguration;
use crate::table_features::TableFeature;
use crate::table_properties::TableProperties;
use crate::{
    Engine, EngineData, FileMeta, KernelError, KernelResult, KernelResultIterator, Result, Version,
    version_as_i64,
};

pub(crate) mod collation_stats;
mod incremental;
mod request;
pub use request::*;
mod info;
pub(crate) mod metrics;
#[cfg(feature = "declarative-plans")]
mod plan;
mod sidecar;
#[cfg(test)]
mod spec_tests;
mod types;

pub(crate) use info::sidecar_action_counts;
pub use info::{CheckpointInfo, CheckpointKind, CheckpointSummary};
use metrics::{CheckpointMetrics, CheckpointPhase};
use sidecar::{
    SidecarReference, SidecarSplitter, SingleSidecarDataIterator, create_sidecar_action_batch,
};
pub use types::SelectedCheckpointType;
#[cfg(test)]
pub(crate) mod tests;

/// Information about a freshly-written checkpoint. Pass it to
/// [`CheckpointWriter::finalize`] to produce the `_last_checkpoint` hint file.
///
/// Unlike [`LastCheckpointHint`], which is used on the read path and has many optional
/// fields, this struct focuses on the write path and all fields are required. Note this
/// is a kernel requirement; the Delta protocol itself marks some of these fields as
/// optional in the `_last_checkpoint` hint. See the [Last Checkpoint File Schema] for
/// more details.
///
/// Construct via [`LastCheckpointHintStats::from_reconciliation_state`].
///
/// # Note
/// This is intended for sophisticated connectors that customize how checkpoints are
/// written. If you are not deeply familiar with the Delta protocol, you may use
/// [`Snapshot::checkpoint`](crate::snapshot::Snapshot::checkpoint), which handles
/// checkpoint writing end-to-end.
///
/// [Last Checkpoint File Schema]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#last-checkpoint-file-schema
#[derive(Debug)]
pub struct LastCheckpointHintStats {
    /// The total number of actions stored in the checkpoint (including actions created
    /// outside the reconciliation iterator, e.g. sidecar actions).
    pub(crate) num_actions: i64,
    /// The total size in bytes of the checkpoint. For V2 checkpoint with sidecars,
    /// this is the sum of the main checkpoint file size and all sidecar file sizes.
    pub(crate) size_in_bytes: i64,
    /// The number of Add-file actions in the checkpoint.
    pub(crate) num_of_add_files: i64,
}

impl LastCheckpointHintStats {
    /// Constructs a `LastCheckpointHintStats` from the fully-exhausted reconciliation state.
    ///
    /// # Parameters
    /// - `state`: fully-exhausted reconciliation iterator state. All data must have been written to
    ///   storage before calling this.
    /// - `size_in_bytes`: total byte size of the checkpoint. For V2 checkpoints with sidecars, the
    ///   caller should include the main checkpoint file size plus all sidecar file sizes.
    /// - `num_sidecars`: number of sidecar actions. Use `0` for V1 checkpoints or V2 checkpoints
    ///   without sidecars.
    ///
    /// # Errors
    /// - If the reconciliation iterator has not been fully exhausted.
    /// - If `size_in_bytes` exceeds `i64::MAX`.
    /// - If `num_sidecars` exceeds `i64::MAX`.
    /// - If `state.actions_count() + num_sidecars` overflows `i64`.
    pub fn from_reconciliation_state(
        state: ActionReconciliationIteratorState,
        size_in_bytes: u64,
        num_sidecars: u64,
    ) -> KernelResult<Self> {
        if !state.is_exhausted() {
            return Err(KernelError::checkpoint_write(
                "Cannot build LastCheckpointHintStats: the reconciliation iterator must be fully \
                 consumed and all data written to storage before finalizing",
            ));
        }
        let size_in_bytes = i64::try_from(size_in_bytes).map_err(|e| {
            KernelError::checkpoint_write(format!("size_in_bytes {size_in_bytes} exceeds i64: {e}"))
        })?;
        let num_sidecars_i64 = i64::try_from(num_sidecars).map_err(|e| {
            KernelError::checkpoint_write(format!("num_sidecars {num_sidecars} exceeds i64: {e}"))
        })?;
        let num_actions = state
            .actions_count()
            .checked_add(num_sidecars_i64)
            .ok_or_else(|| {
                KernelError::checkpoint_write(format!(
                    "checkpoint action count overflowed i64: {} + {num_sidecars}",
                    state.actions_count()
                ))
            })?;
        Ok(Self {
            num_actions,
            size_in_bytes,
            num_of_add_files: state.add_actions_count(),
        })
    }
}

#[derive(Debug)]
pub(crate) struct WrittenCheckpointInfo {
    /// Metadata of the main checkpoint file.
    pub(crate) file_meta: FileMeta,
    /// Stats for the `_last_checkpoint` hint.
    pub(crate) last_checkpoint_stats: LastCheckpointHintStats,
    /// Retained Remove actions selected by reconciliation.
    pub(crate) num_remove_files: u64,
    /// Actual sidecar files written, excluding the main checkpoint file.
    pub(crate) num_sidecars: u64,
    /// Sidecar references carried forward without rewriting their parquet files.
    pub(crate) num_reused_sidecars: u64,
}

/// Schemas and configs needed for building the checkpoint read/output schemas.
#[derive(Debug, Clone)]
struct CheckpointSchemaContext {
    stats_config: StatsTransformConfig,
    /// The checkpoint schema before table-specific fields like
    /// `stats_parsed` and `partitionValues_parsed` are injected.
    checkpoint_base_schema: SchemaRef,
    stats_schema: SchemaRef,
    partition_schema: Option<SchemaRef>,
    is_v2: bool,
}

/// Default value for [`SidecarOptions::file_actions_per_sidecar_hint`].
/// It's the suggested upper bound of file actions (`add` and `remove`) per sidecar file when
/// the caller does not provide an explicit hint.
pub const DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT: usize = 50_000;

/// Specifies the checkpoint format and behavior.
#[derive(Debug)]
pub enum CheckpointSpec {
    /// Write a checkpoint following the V1 spec, the original checkpoint format, without
    /// sidecar files or checkpoint metadata. See [V1 spec] for more details.
    ///
    /// [V1 spec]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#v1-spec
    V1,
    /// Write a checkpoint following the V2 spec, which allows putting file actions (`add`
    /// and `remove`) in sidecar files. Requires the `v2Checkpoint` reader/writer feature.
    /// See [V2 spec] and [`V2CheckpointConfig::WithSidecar`] for more details.
    ///
    /// [V2 spec]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#v2-spec
    V2(V2CheckpointConfig),
}

/// Configuration for V2 checkpoints.
///
/// Note: "File actions" here means `add` and `remove` actions. "Non-file actions" means
/// the rest (`protocol`, `metaData`, `txn`, etc.).
#[derive(Debug)]
pub enum V2CheckpointConfig {
    /// Write a V2 checkpoint without sidecar files.
    NoSidecar,
    /// Write a V2 checkpoint with file actions split into [Sidecar Files]. A main
    /// checkpoint file is written, with one `sidecar` action pointing to each sidecar file.
    ///
    /// # Benefits of Sidecars
    /// - **Read parallelism**: readers can fetch sidecars in parallel.
    /// - **Smaller main checkpoint**: callers that only need non-file actions (e.g. `protocol`,
    ///   `metaData`) can skip the sidecars entirely.
    ///
    /// # Note
    /// Sidecars add extra write cost (one parquet file per sidecar).
    ///
    /// [Sidecar Files]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#sidecar-files
    WithSidecar {
        /// Suggested number of file actions per sidecar file. When there are X file actions,
        /// the number of sidecars will roughly be `X / file_actions_per_sidecar_hint`.
        ///
        /// This is a hint, not a strict limit, because file actions are stored in `EngineData`
        /// batches that cannot be split. For example, if the hint is 99 but a single
        /// `EngineData` batch contains 100 file actions, all 100 will be written to one sidecar.
        ///
        /// When `None`, kernel uses [`DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT`] (50,000) as the
        /// default.
        file_actions_per_sidecar_hint: Option<usize>,
    },
}

/// Schema of the `_last_checkpoint` file
/// We cannot use `LastCheckpointInfo::to_schema()` as it would include the 'checkpoint_schema'
/// field, which is only known at runtime.
static LAST_CHECKPOINT_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "version": LONG,
    not_null "size": LONG,
    nullable "parts": LONG,
    nullable "sizeInBytes": LONG,
    nullable "numOfAddFiles": LONG,
};

/// Action fields shared by V1 and V2 checkpoint schemas.
fn base_checkpoint_action_fields() -> [&'static LazyLock<StructField>; 7] {
    [
        &ADD_FIELD,
        &REMOVE_FIELD,
        &METADATA_FIELD,
        &PROTOCOL_FIELD,
        &SET_TRANSACTION_FIELD,
        &DOMAIN_METADATA_FIELD,
        &SIDECAR_FIELD,
    ]
}

/// Schema for V1 checkpoints (without checkpointMetadata action)
static CHECKPOINT_ACTIONS_SCHEMA_V1: LazyLock<SchemaRef> =
    lazy_schema_ref! { ..(base_checkpoint_action_fields()) };

/// Schema for V2 checkpoints (includes checkpointMetadata action). JSON checkpoints do not embed
/// a schema, so readers assume this schema for them.
pub(crate) static CHECKPOINT_ACTIONS_SCHEMA_V2: LazyLock<SchemaRef> = lazy_schema_ref! {
    ..(base_checkpoint_action_fields()),
    (&CHECKPOINT_METADATA_FIELD),
};

/// Orchestrates the process of creating a checkpoint for a table.
///
/// The [`CheckpointWriter`] is the entry point for generating checkpoint data for a Delta table.
/// It automatically selects the appropriate checkpoint format (V1/V2) based on whether the table
/// supports the `v2Checkpoints` reader/writer feature.
///
/// # Warning
/// The checkpoint data must be fully written to storage before calling
/// [`CheckpointWriter::finalize`]. Failing to do so may result in data loss or corruption.
///
/// # See Also
/// See the [module-level documentation](self) for the complete checkpoint workflow
#[derive(Debug, Clone)]
pub struct CheckpointWriter {
    /// Reference to the snapshot (i.e. version) of the table being checkpointed
    pub(crate) snapshot: SnapshotRef,

    /// The version of the snapshot being checkpointed.
    /// Note: Although the version is stored as a u64 in the snapshot, it is stored as an i64
    /// field here to avoid multiple type conversions.
    version: i64,

    naming: V2CheckpointNaming,
    schema_context: CheckpointSchemaContext,
    read_schema: SchemaRef,
}

impl RetentionCalculator for CheckpointWriter {
    fn table_properties(&self) -> &TableProperties {
        self.snapshot.table_properties()
    }
}

impl CheckpointWriter {
    /// Creates a new [`CheckpointWriter`] for the given snapshot.
    pub(crate) fn try_new(snapshot: SnapshotRef, engine: &dyn Engine) -> Result<Self> {
        let is_v2 = snapshot
            .table_configuration()
            .is_feature_supported(&TableFeature::V2Checkpoint);
        Self::try_new_for_format(snapshot, engine, is_v2, V2CheckpointNaming::Classic)
    }

    pub(crate) fn try_new_for_format(
        snapshot: SnapshotRef,
        engine: &dyn Engine,
        is_v2: bool,
        naming: V2CheckpointNaming,
    ) -> Result<Self> {
        snapshot
            .table_configuration()
            .ensure_read_write_supported()?;

        ensure_standalone_checkpoint_supported(snapshot.table_configuration())?;

        // We disallow checkpointing if the Snapshot is not published. If we didn't, this could
        // create gaps in the version history, thereby breaking old readers.
        snapshot.log_segment().validate_published()?;

        let schema_context = Self::checkpoint_schema_context(&snapshot, engine, is_v2)?;
        let read_schema = build_checkpoint_read_schema(
            &schema_context.checkpoint_base_schema,
            &schema_context.stats_schema,
            schema_context.partition_schema.as_deref(),
        )?;
        Ok(Self {
            version: version_as_i64(snapshot.version())?,
            snapshot,
            naming: if is_v2 {
                naming
            } else {
                V2CheckpointNaming::Classic
            },
            schema_context,
            read_schema,
        })
    }

    /// Returns the output path for this writer.
    pub fn checkpoint_path(&self) -> KernelResult<Url> {
        let root = self.snapshot.table_root();
        let version = self.snapshot.version();
        let path = match self.naming {
            V2CheckpointNaming::Classic => {
                ParsedLogPath::new_classic_parquet_checkpoint(root, version)
            }
            V2CheckpointNaming::UuidParquet => {
                ParsedLogPath::new_uuid_parquet_checkpoint(root, version)
            }
            V2CheckpointNaming::UuidJson => {
                ParsedLogPath::new_uuid_checkpoint(root, version, "json")
            }
        }?;
        Ok(path.location)
    }

    fn write_root(
        &self,
        engine: &dyn Engine,
        path: &Url,
        data: crate::FileDataReadResultIterator,
        metrics: &CheckpointMetrics,
    ) -> KernelResult<u64> {
        if self.naming == V2CheckpointNaming::UuidJson {
            let batches = data.map(|batch| batch.map(FilteredEngineData::with_all_rows_selected));
            let size = engine
                .json_handler()
                .write_json_file(path, Box::new(batches), false)?;
            metrics.record_json_root(size);
            Ok(size)
        } else {
            metrics.write_parquet_file(engine.parquet_handler().as_ref(), path.clone(), data, false)
        }
    }

    /// Returns the checkpoint data to be written to the checkpoint file.
    ///
    /// This method reads actions from the log segment, processes them for checkpoint creation,
    /// and applies stats transforms based on table properties:
    /// - `delta.checkpoint.writeStatsAsJson` (default: true)
    /// - `delta.checkpoint.writeStatsAsStruct` (default: false)
    ///
    /// The returned [`ActionReconciliationIterator`] yields [`FilteredEngineData`] batches with
    /// stats transforms already applied. Use [`ActionReconciliationIterator::state`] to get the
    /// shared state for building a [`LastCheckpointHintStats`] after the iterator is exhausted.
    /// Direct writer iteration does not collect [`crate::metrics::CheckpointProcessingStats`].
    ///
    /// # Engine Usage
    ///
    /// ```ignore
    /// let mut checkpoint_data = writer.checkpoint_data(&engine)?;
    /// let state = checkpoint_data.state();
    /// while let Some(batch) = checkpoint_data.next() {
    ///     let data = batch?.apply_selection_vector()?;
    ///     parquet_writer.write(&data).await?;
    /// }
    /// drop(checkpoint_data);
    /// let state = Arc::into_inner(state)
    ///     .ok_or(KernelError::internal_error("checkpoint state Arc still has other references"))?;
    /// let last_checkpoint_stats =
    ///     LastCheckpointHintStats::from_reconciliation_state(state, size_in_bytes, 0)?;
    /// writer.finalize(&engine, &last_checkpoint_stats)?;
    /// ```
    // Implementation overview:
    // 1. Determines whether to write a V1 or V2 checkpoint based on `v2Checkpoints` feature
    // 2. Builds a read schema with stats_parsed for COALESCE expressions
    // 3. Reads actions from the log segment and deduplicates via reconciliation
    // 4. Applies stats transforms (COALESCE/drop) to each reconciled batch
    // 5. Chains the checkpoint metadata action for V2 checkpoints
    pub fn checkpoint_data(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<ActionReconciliationIterator> {
        self.checkpoint_data_with_schema(engine, CheckpointMetrics::disabled())
            .map(|(data, _)| data)
    }

    /// Prepares checkpoint data and its output schema using the same replay for collation sampling.
    fn checkpoint_data_with_schema(
        &self,
        engine: &dyn Engine,
        metrics: CheckpointMetrics,
    ) -> KernelResult<(ActionReconciliationIterator, SchemaRef)> {
        self.checkpoint_data_with_schema_internal(engine, metrics, true)
    }

    fn checkpoint_data_with_schema_internal(
        &self,
        engine: &dyn Engine,
        metrics: CheckpointMetrics,
        append_checkpoint_metadata: bool,
    ) -> KernelResult<(ActionReconciliationIterator, SchemaRef)> {
        let actions = self.snapshot.log_segment().read_actions_for_checkpoint(
            engine,
            self.read_schema.clone(),
            metrics.clone(),
        )?;

        self.reconcile_checkpoint_actions_with_retention(
            engine,
            actions,
            self.deleted_file_retention_timestamp()?,
            self.get_transaction_expiration_timestamp()?,
            metrics,
            append_checkpoint_metadata,
        )
    }

    fn reconcile_checkpoint_actions_with_retention(
        &self,
        engine: &dyn Engine,
        actions: impl KernelResultIterator<ActionsBatch> + 'static,
        file_retention_timestamp: i64,
        transaction_expiration_timestamp: Option<i64>,
        metrics: CheckpointMetrics,
        append_checkpoint_metadata: bool,
    ) -> KernelResult<(ActionReconciliationIterator, SchemaRef)> {
        // Process actions through reconciliation
        let mut processor = ActionReconciliationProcessor::new(
            file_retention_timestamp,
            transaction_expiration_timestamp,
            self.snapshot.table_configuration().dv_normalization_root(),
        );
        self.reconcile_checkpoint_actions(
            engine,
            actions,
            move |batch| processor.process_actions_batch(batch).map(Some),
            metrics,
            append_checkpoint_metadata,
            collation_stats::StatsSchemaSource::FirstActiveAdd(None),
        )
    }

    fn reconcile_checkpoint_actions(
        &self,
        engine: &dyn Engine,
        actions: impl KernelResultIterator<ActionsBatch> + 'static,
        mut process: impl FnMut(ActionsBatch) -> KernelResult<Option<ActionReconciliationBatch>>
        + Send
        + 'static,
        metrics: CheckpointMetrics,
        append_checkpoint_metadata: bool,
        stats_source: collation_stats::StatsSchemaSource<'_>,
    ) -> KernelResult<(ActionReconciliationIterator, SchemaRef)> {
        let reconciliation_metrics = metrics.clone();
        let mut checkpoint_data = actions
            // A strict attempt stops pulling batches at the first disqualifying action.
            .map_while(move |batch| {
                batch
                    .and_then(|batch| {
                        let _timer = reconciliation_metrics.start(CheckpointPhase::Reconciliation);
                        process(batch)
                    })
                    .transpose()
            })
            .fuse()
            .filter_ok(HasSelectionVector::has_selected_rows);

        let context = &self.schema_context;
        let (stats_schema, buffered) =
            if let collation_stats::StatsSchemaSource::Fixed(stats) = stats_source {
                (stats.clone(), Vec::new())
            } else if context.stats_config.write_stats_as_struct
                && self.snapshot.table_configuration().has_collations_feature()
            {
                collation_stats::checkpoint_stats_schema(
                    &self.snapshot,
                    context.stats_schema.clone(),
                    &mut checkpoint_data,
                    match stats_source {
                        collation_stats::StatsSchemaSource::FirstActiveAdd(if_no_add) => if_no_add,
                        collation_stats::StatsSchemaSource::Fixed(_) => None,
                    },
                )?
            } else {
                (context.stats_schema.clone(), Vec::new())
            };
        let (output_schema, transform_expr) = build_checkpoint_transform(
            &context.stats_config,
            &self.read_schema,
            &stats_schema,
            context.partition_schema.as_ref(),
        )?;

        // Create the expression evaluator for the checkpoint transform.
        // The transform is applied to reconciled action batches only (not checkpoint metadata).
        let evaluator = engine.evaluation_handler().new_expression_evaluator(
            self.read_schema.clone(),
            transform_expr,
            output_schema.clone().into(),
        )?;

        // Apply stats transform to each reconciled batch
        let checkpoint_data = buffered.into_iter().map(Ok).chain(checkpoint_data);
        let transformed = checkpoint_data.map(move |batch_result| {
            let batch = batch_result?;
            let _timer = metrics.start(CheckpointPhase::StatsTransform);
            let (data, sv) = batch.filtered_data.into_parts();
            let transformed = evaluator.evaluate(data.as_ref())?;
            Ok(ActionReconciliationBatch {
                filtered_data: FilteredEngineData::try_new(transformed, sv)?,
                actions_count: batch.actions_count,
                add_actions_count: batch.add_actions_count,
                remove_actions_count: batch.remove_actions_count,
            })
        });

        // For V2 checkpoints, chain the checkpoint metadata batch after the transformed
        // action stream. The metadata batch is created with the output schema directly,
        // bypassing the stats transform (it has no add actions to transform).
        let checkpoint_metadata = (self.schema_context.is_v2 && append_checkpoint_metadata)
            .then(|| self.create_checkpoint_metadata_batch(engine, &output_schema));

        Ok((
            ActionReconciliationIterator::new(Box::new(transformed.chain(checkpoint_metadata))),
            output_schema,
        ))
    }

    /// Finalizes checkpoint creation by saving metadata about the checkpoint.
    ///
    /// # Important
    /// This method **must** be called only after:
    /// 1. The checkpoint data iterator has been fully exhausted
    /// 2. All data has been successfully written to object storage
    ///
    /// # Parameters
    /// - `engine`: Implementation of [`Engine`] APIs.
    /// - `last_checkpoint_stats`: The [`LastCheckpointHintStats`] containing fields needed to write
    ///   the `_last_checkpoint` file.
    ///
    /// # Returns: `Ok` if the checkpoint was successfully finalized
    // Internally, this method:
    // 1. Creates the `_last_checkpoint` data with `create_last_checkpoint_data`
    // 2. Writes the `_last_checkpoint` data to the `_last_checkpoint` file in the delta log
    pub fn finalize(
        self,
        engine: &dyn Engine,
        last_checkpoint_stats: &LastCheckpointHintStats,
    ) -> KernelResult<()> {
        self.finalize_with_root(engine, last_checkpoint_stats, None)
    }

    pub(crate) fn finalize_with_root(
        self,
        engine: &dyn Engine,
        last_checkpoint_stats: &LastCheckpointHintStats,
        uuid_root: Option<&ParsedLogPath>,
    ) -> KernelResult<()> {
        // Skip writing `_last_checkpoint` if the existing hint already points to a newer
        // checkpoint, to avoid regressing the hint.
        let checkpoint_version = self.snapshot.version();
        if let Some(hint_version) = self.snapshot.log_segment().last_checkpoint_version()
            && hint_version > checkpoint_version
        {
            info!(
                hint_version,
                checkpoint_version,
                "Skipping _last_checkpoint write: existing hint is newer than checkpoint"
            );
            return Ok(());
        }

        let data = create_last_checkpoint_data(
            engine,
            self.version,
            last_checkpoint_stats.num_actions,
            last_checkpoint_stats.num_of_add_files,
            last_checkpoint_stats.size_in_bytes,
            uuid_root,
        );

        let last_checkpoint_path = LastCheckpointHint::path(&self.snapshot.log_segment().log_root)?;

        // Write the `_last_checkpoint` file to `table/_delta_log/_last_checkpoint`
        let filtered_data = FilteredEngineData::with_all_rows_selected(data?);
        engine.json_handler().write_json_file(
            &last_checkpoint_path,
            Box::new(std::iter::once(Ok(filtered_data))),
            true,
        )?;

        Ok(())
    }

    pub(crate) fn write_v2_checkpoint_with_sidecars(
        &self,
        engine: &dyn Engine,
        file_actions_per_sidecar_hint: usize,
        metrics: CheckpointMetrics,
    ) -> KernelResult<WrittenCheckpointInfo> {
        let (data, schema) =
            self.checkpoint_data_with_schema_internal(engine, metrics.clone(), false)?;
        let state = data.state();
        let mut output = SidecarOutput::default();
        self.write_sidecar_phase(
            engine,
            file_actions_per_sidecar_hint,
            data,
            &schema,
            &mut output,
            &metrics,
        )?;
        self.finish_sidecar_checkpoint(
            engine,
            state,
            schema,
            output,
            ReusedSidecars::default(),
            metrics,
        )
    }

    fn write_sidecar_phase(
        &self,
        engine: &dyn Engine,
        file_actions_per_sidecar_hint: usize,
        data_iter: ActionReconciliationIterator,
        output_schema: &SchemaRef,
        output: &mut SidecarOutput,
        metrics: &CheckpointMetrics,
    ) -> KernelResult<()> {
        let splitter = SidecarSplitter::new_mut_shared(
            data_iter,
            engine.evaluation_handler().as_ref(),
            output_schema.clone(),
            metrics.clone(),
        )?;
        loop {
            if let Some(entry) = write_single_sidecar(
                engine,
                &splitter,
                file_actions_per_sidecar_hint,
                self.snapshot.table_root(),
                self.snapshot.version(),
                metrics,
            )? {
                output.references.push(entry);
            }
            if splitter
                .lock()
                .map_err(|e| {
                    KernelError::internal_error(format!("sidecar splitter lock poisoned: {e}"))
                })?
                .is_exhausted()
            {
                break;
            }
        }
        let splitter = Arc::into_inner(splitter)
            .ok_or_else(|| {
                KernelError::internal_error("sidecar splitter Arc should have no other references")
            })?
            .into_inner()
            .map_err(|e| {
                KernelError::internal_error(format!("sidecar splitter lock poisoned: {e}"))
            })?;
        output
            .non_file_batches
            .extend(splitter.into_non_file_batches());
        Ok(())
    }

    fn finish_sidecar_checkpoint(
        &self,
        engine: &dyn Engine,
        iter_state: Arc<ActionReconciliationIteratorState>,
        output_schema: SchemaRef,
        output: SidecarOutput,
        reused: ReusedSidecars,
        metrics: CheckpointMetrics,
    ) -> KernelResult<WrittenCheckpointInfo> {
        let mut sidecar_references = output.references;
        let mut non_file_batches = output.non_file_batches;
        let num_reused_sidecars = reused.references.len() as u64;
        if !reused.references.is_empty() {
            let mut references = reused.references;
            references.append(&mut sidecar_references);
            sidecar_references = references;
        }

        let sidecar_sizes_sum = sidecar_references
            .iter()
            .try_fold(0u64, |acc, reference| {
                acc.checked_add(reference.file_meta.size)
            })
            .ok_or_else(|| KernelError::internal_error("sidecar sizes sum overflowed u64"))?;
        let sidecar_count = sidecar_references.len() as u64;

        let num_adds = checked_sum_action_counts(iter_state.add_actions_count(), reused.num_adds)?;
        let num_removes =
            checked_sum_action_counts(iter_state.remove_actions_count(), reused.num_removes)?;
        let num_remove_files = u64::try_from(num_removes)
            .map_err(|_| KernelError::internal_error("Negative Remove count"))?;
        let tags = Some(HashMap::from([
            (
                SIDECAR_NUM_ACTIONS_TAG.to_owned(),
                checked_sum_action_counts(num_adds, num_removes)?.to_string(),
            ),
            (
                SIDECAR_SIZE_IN_BYTES_TAG.to_owned(),
                sidecar_sizes_sum.to_string(),
            ),
            (
                CHECKPOINT_NUM_ADD_FILES_TAG.to_owned(),
                num_adds.to_string(),
            ),
            (
                SIDECAR_FILE_SCHEMA_TAG.to_owned(),
                serde_json::to_string(&output_schema.project(&["add", "remove"])?)?,
            ),
        ]));
        let metadata =
            self.create_checkpoint_metadata_batch_with_tags(engine, &output_schema, tags)?;
        non_file_batches.push(metadata.filtered_data.apply_selection_vector()?);

        // Sidecar action rows populate only the sidecar column. Reused references keep their
        // base tags; newly written sidecars have null tags.
        let sidecar_batch =
            create_sidecar_action_batch(engine, &output_schema, &sidecar_references)?;

        // Write main checkpoint file: non-file actions + sidecar references
        let checkpoint_path = self.checkpoint_path()?;
        let main_data: Box<dyn KernelResultIterator<Box<dyn EngineData>>> =
            Box::new(non_file_batches.into_iter().chain(sidecar_batch).map(Ok));
        let main_size = self.write_root(engine, &checkpoint_path, main_data, &metrics)?;

        // size_in_bytes covers the main checkpoint file plus all sidecar files.
        let mut info = build_written_checkpoint_info(
            engine,
            &checkpoint_path,
            iter_state,
            main_size,
            sidecar_sizes_sum,
            sidecar_count,
            &metrics,
        )?;
        // The generated metadata row and inherited actions bypass output replay.
        let inherited_actions = checked_sum_action_counts(reused.num_adds, reused.num_removes)?;
        info.last_checkpoint_stats.num_actions = checked_sum_action_counts(
            info.last_checkpoint_stats.num_actions,
            checked_sum_action_counts(inherited_actions, 1)?,
        )?;
        info.last_checkpoint_stats.num_of_add_files = num_adds;
        info.num_remove_files = num_remove_files;
        info.num_reused_sidecars = num_reused_sidecars;
        Ok(info)
    }

    /// Writes an inline checkpoint using the writer's resolved V1 or V2 schema.
    pub(crate) fn write_checkpoint_without_sidecars(
        &self,
        engine: &dyn Engine,
        metrics: CheckpointMetrics,
    ) -> KernelResult<WrittenCheckpointInfo> {
        let checkpoint_path = self.checkpoint_path()?;
        let (data_iter, _) = self.checkpoint_data_with_schema(engine, metrics.clone())?;
        let state = data_iter.state();
        let preparation_metrics = metrics.clone();
        let lazy_data = data_iter.map(move |r| {
            r.and_then(|f| {
                let _timer = preparation_metrics.start(CheckpointPhase::OutputPreparation);
                f.apply_selection_vector()
            })
        });
        let main_size = self.write_root(engine, &checkpoint_path, Box::new(lazy_data), &metrics)?;

        build_written_checkpoint_info(
            engine,
            &checkpoint_path,
            state,
            main_size,
            0, /* sidecar_sizes_sum */
            0, /* sidecar_count */
            &metrics,
        )
    }

    /// Creates the checkpoint metadata action for V2 checkpoints.
    ///
    /// This function generates the [`CheckpointMetadata`] action that must be included in the
    /// V2 spec checkpoint file. This action contains metadata about the checkpoint, particularly
    /// its version and tags.
    ///
    /// # Implementation Details
    ///
    /// The function creates a single-row [`EngineData`] batch using the output checkpoint
    /// schema, with all action fields (add, remove, etc.) set to null except for the
    /// `checkpointMetadata` field. This ensures the checkpoint metadata batch has the same
    /// schema as other action batches, allowing them to be written to the same Parquet file.
    ///
    /// The batch is created directly with the output schema and does not go through the stats
    /// transform pipeline, since it contains no `add` actions to transform.
    ///
    /// # Returns:
    /// An [`ActionReconciliationBatch`] including the single-row [`EngineData`] batch along with
    /// an accompanying selection vector with a single `true` value, indicating the action in
    /// the batch should be included in the checkpoint.
    fn create_checkpoint_metadata_batch(
        &self,
        engine: &dyn Engine,
        schema: &SchemaRef,
    ) -> KernelResult<ActionReconciliationBatch> {
        self.create_checkpoint_metadata_batch_with_tags(engine, schema, None)
    }

    fn create_checkpoint_metadata_batch_with_tags(
        &self,
        engine: &dyn Engine,
        schema: &SchemaRef,
        tags: Option<HashMap<String, String>>,
    ) -> KernelResult<ActionReconciliationBatch> {
        let checkpoint_metadata_value: Scalar = CheckpointMetadata {
            version: self.version,
            tags,
        }
        .into();

        // Build an action row with only the checkpointMetadata field set; all others null.
        let row: Vec<Scalar> = schema
            .fields()
            .map(|field| {
                if field.name() == CHECKPOINT_METADATA_NAME {
                    checkpoint_metadata_value.clone()
                } else {
                    Scalar::null(field.data_type().clone())
                }
            })
            .collect();
        let checkpoint_metadata_batch = engine
            .evaluation_handler()
            .create_many(schema.clone(), vec![row])?;

        let filtered_data = FilteredEngineData::with_all_rows_selected(checkpoint_metadata_batch);

        Ok(ActionReconciliationBatch {
            filtered_data,
            actions_count: 1,
            add_actions_count: 0,
            remove_actions_count: 0,
        })
    }

    /// Helper for computing the checkpoint schema context from the snapshot and engine.
    fn checkpoint_schema_context(
        snapshot: &SnapshotRef,
        engine: &dyn Engine,
        is_v2: bool,
    ) -> KernelResult<CheckpointSchemaContext> {
        let tc = snapshot.table_configuration();
        let config = StatsTransformConfig::from_table_properties(snapshot.table_properties());

        let base_schema = if is_v2 {
            CHECKPOINT_ACTIONS_SCHEMA_V2.clone()
        } else {
            CHECKPOINT_ACTIONS_SCHEMA_V1.clone()
        };

        // Get clustering columns so they are always included in stats per the Delta protocol.
        let physical_clustering_columns =
            snapshot.reader().get_physical_clustering_columns(engine)?;

        // Get stats schema from table configuration.
        // This already excludes partition columns and applies column mapping.
        let stats_schema = tc
            .stats_schema_builder()
            .with_required_physical_columns(physical_clustering_columns.as_deref())
            .build()?;
        // Build partition schema for partitionValues_parsed (None for non-partitioned tables)
        let partition_schema = tc.build_partition_values_parsed_schema();
        Ok(CheckpointSchemaContext {
            stats_config: config,
            checkpoint_base_schema: base_schema,
            stats_schema,
            partition_schema,
            is_v2,
        })
    }
}

/// Returns an error if Kernel does not support writing standalone (V1/V2) checkpoints for the
/// table.
#[cfg_attr(not(feature = "adaptive-metadata-in-dev"), allow(unused_variables))]
pub(crate) fn ensure_standalone_checkpoint_supported(
    table_configuration: &TableConfiguration,
) -> KernelResult<()> {
    // TODO(#3683): support standalone checkpoints for adaptiveMetadata tables.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    if table_configuration.is_feature_enabled(&TableFeature::AdaptiveMetadataPreview) {
        return Err(KernelError::unsupported(
            "Standalone checkpoints are not yet supported for tables with adaptiveMetadata enabled",
        ));
    }
    Ok(())
}

/// Creates the data for the _last_checkpoint file containing checkpoint metadata. Factored out to
/// facilitate testing.
///
/// # Parameters
/// - `engine`: Engine for data processing
/// - `version`: Table version number
/// - `actions_counter`: Total actions count
/// - `add_actions_counter`: Add actions count
/// - `size_in_bytes`: Total bytes including sidecars
/// - `uuid_root`: Verified root metadata for a UUID-named checkpoint
///
/// # Returns
/// A new [`EngineData`] batch with the `_last_checkpoint` fields:
/// - `version` (i64, required): Table version number
/// - `size` (i64, required): Total actions count
/// - `parts` (i64, optional): Always None for single-file checkpoints
/// - `sizeInBytes` (i64, optional): Size of checkpoint file in bytes
/// - `numOfAddFiles` (i64, optional): Number of Add actions
/// - `v2Checkpoint` (struct, UUID roots only): File name, root size and modification time
///
/// TODO(#838): Add `checksum` field to `_last_checkpoint` file
/// TODO(#839): Add `checkpoint_schema` field to `_last_checkpoint` file
/// TODO(#1054): Add `tags` field to `_last_checkpoint` file
pub(crate) fn create_last_checkpoint_data(
    engine: &dyn Engine,
    version: i64,
    actions_counter: i64,
    add_actions_counter: i64,
    size_in_bytes: i64,
    uuid_root: Option<&ParsedLogPath>,
) -> KernelResult<Box<dyn EngineData>> {
    let mut row = vec![
        version.into(),
        actions_counter.into(),
        None::<i64>.into(), // parts = None since we only support single-part checkpoints
        size_in_bytes.into(),
        add_actions_counter.into(),
    ];
    // UUID writers may race at the same version. Bind the hint to the exact verified root.
    let schema = if let Some(root) = uuid_root {
        let root_schema = schema_ref! {
            not_null "path": STRING,
            not_null "sizeInBytes": LONG,
            not_null "modificationTime": LONG,
        };
        let size = i64::try_from(root.location.size)
            .map_err(|_| KernelError::checkpoint_write("UUID root size exceeds i64"))?;
        row.push(Scalar::Struct(StructData::try_new(
            root_schema.clone(),
            vec![
                root.filename.clone().into(),
                size.into(),
                root.location.last_modified.into(),
            ],
        )?));
        schema_ref! {
            ..(LAST_CHECKPOINT_SCHEMA.fields()),
            not_null "v2Checkpoint": (root_schema),
        }
    } else {
        LAST_CHECKPOINT_SCHEMA.clone()
    };
    engine.evaluation_handler().create_many(schema, vec![row])
}

/// Writes one sidecar file. Returns `None` if the splitter yielded no rows for this sidecar.
fn write_single_sidecar(
    engine: &dyn Engine,
    splitter: &Arc<Mutex<SidecarSplitter>>,
    file_actions_per_sidecar_hint: usize,
    table_root: &Url,
    version: Version,
    metrics: &CheckpointMetrics,
) -> KernelResult<Option<SidecarReference>> {
    let mut iter =
        SingleSidecarDataIterator::new(splitter.clone(), file_actions_per_sidecar_hint)?.peekable();
    if iter.peek().is_none() {
        return Ok(None);
    }
    let (filename, sidecar_url) = path::new_sidecar(table_root, version)?;
    let written_size = metrics.write_parquet_file(
        engine.parquet_handler().as_ref(),
        sidecar_url.clone(),
        Box::new(iter),
        true,
    )?;
    let meta = verify_written_file(engine, &sidecar_url, written_size, metrics)?;
    Ok(Some(SidecarReference {
        path: filename,
        file_meta: meta,
        tags: None,
    }))
}

#[derive(Default)]
struct SidecarOutput {
    references: Vec<SidecarReference>,
    non_file_batches: Vec<Box<dyn EngineData>>,
}

#[derive(Default)]
struct ReusedSidecars {
    references: Vec<SidecarReference>,
    num_adds: i64,
    num_removes: i64,
}

fn checked_sum_action_counts(left: i64, right: i64) -> KernelResult<i64> {
    left.checked_add(right)
        .ok_or_else(|| KernelError::checkpoint_write("checkpoint action count overflow"))
}

/// Verifies that the size the parquet writer reported matches the size the storage layer reports
/// via `head`, guarding against a truncated or partially-written file. `path` names the file in
/// the error message.
fn verify_written_size(path: &Url, written_size: u64, observed_size: u64) -> KernelResult<()> {
    if written_size != observed_size {
        let format = if path.path().ends_with(".json") {
            "json"
        } else {
            "parquet"
        };
        return Err(KernelError::generic(format!(
            "{format} file size mismatch at {path}: writer reported {written_size} bytes, \
             storage reports {observed_size} bytes"
        )));
    }
    Ok(())
}

fn verify_written_file(
    engine: &dyn Engine,
    path: &Url,
    written_size: u64,
    metrics: &CheckpointMetrics,
) -> KernelResult<FileMeta> {
    let _timer = metrics.start(CheckpointPhase::Verification);
    let meta = engine.storage_handler().head(path)?;
    verify_written_size(path, written_size, meta.size)?;
    Ok(meta)
}

fn build_written_checkpoint_info(
    engine: &dyn Engine,
    checkpoint_path: &Url,
    state: Arc<ActionReconciliationIteratorState>,
    written_size: u64,
    sidecar_sizes_sum: u64,
    sidecar_count: u64,
    metrics: &CheckpointMetrics,
) -> KernelResult<WrittenCheckpointInfo> {
    let file_meta = verify_written_file(engine, checkpoint_path, written_size, metrics)?;
    let total_size_in_bytes = file_meta
        .size
        .checked_add(sidecar_sizes_sum)
        .ok_or_else(|| {
            KernelError::internal_error("checkpoint total size_in_bytes overflowed u64")
        })?;
    let num_remove_files = state.remove_actions_count() as u64;
    let state = Arc::into_inner(state).ok_or_else(|| {
        KernelError::internal_error("ActionReconciliationIteratorState Arc has other references")
    })?;
    let last_checkpoint_stats = LastCheckpointHintStats::from_reconciliation_state(
        state,
        total_size_in_bytes,
        sidecar_count,
    )?;
    Ok(WrittenCheckpointInfo {
        file_meta,
        last_checkpoint_stats,
        num_remove_files,
        num_sidecars: sidecar_count,
        num_reused_sidecars: 0,
    })
}
