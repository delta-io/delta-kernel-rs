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
//! ## Checkpoint naming
//!
//! Kernel writes classic checkpoint filenames. Only UUID-named roots can embed sidecar
//! references and non-file actions in `_last_checkpoint` for both Kernel and Delta Spark.
//!
//! [`CheckpointMetadata`]: crate::actions::CheckpointMetadata
//! [`FileMeta`]: crate::FileMeta
//! [`LastCheckpointHint`]: crate::last_checkpoint_hint::LastCheckpointHint
//! [`Snapshot::checkpoint`]: crate::Snapshot::checkpoint
//! [`Snapshot::create_checkpoint_writer`]: crate::Snapshot::create_checkpoint_writer
use std::num::NonZeroUsize;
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
    ADD_FIELD, CHECKPOINT_METADATA_FIELD, CHECKPOINT_METADATA_NAME, CheckpointMetadata,
    DOMAIN_METADATA_FIELD, METADATA_FIELD, PROTOCOL_FIELD, REMOVE_FIELD, SET_TRANSACTION_FIELD,
    SIDECAR_FIELD, SIDECAR_FILE_SCHEMA_TAG,
};
use crate::engine_data::FilteredEngineData;
use crate::expressions::Scalar;
use crate::last_checkpoint_hint::{LastCheckpointHint, LastCheckpointV2};
use crate::log_replay::HasSelectionVector;
use crate::path::{self, ParsedLogPath};
use crate::schema::{SchemaRef, StructField, StructType, lazy_schema_ref};
use crate::snapshot::SnapshotRef;
use crate::table_configuration::TableConfiguration;
use crate::table_features::TableFeature;
use crate::table_properties::TableProperties;
use crate::{
    Engine, EngineData, FileMeta, KernelError, KernelResult, KernelResultIterator, Result, Version,
    version_as_i64,
};

pub(crate) mod collation_stats;
mod info;
pub(crate) mod metrics;
#[cfg(feature = "declarative-plans")]
mod plan;
mod sidecar;
#[cfg(all(test, feature = "declarative-plans"))]
mod spec_tests;
mod types;

pub use info::{CheckpointInfo, CheckpointKind};
use metrics::{CheckpointMetrics, CheckpointPhase};
use sidecar::{SidecarSplitter, SingleSidecarDataIterator, create_sidecar_action_batch};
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
        Self::from_reconciliation_state_with_checkpoint_metadata(
            state,
            size_in_bytes,
            num_sidecars,
            0, /* num_checkpoint_metadata_actions */
        )
    }

    /// For V2 checkpoints with sidecars, the writer adds one `checkpointMetadata` row to the
    /// checkpoint root after reconciliation. For inline V2 checkpoints, the reconciliation
    /// iterator already counts that row.
    fn from_reconciliation_state_with_checkpoint_metadata(
        state: ActionReconciliationIteratorState,
        size_in_bytes: u64,
        num_sidecars: u64,
        num_checkpoint_metadata_actions: i64,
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
        let num_sidecars = i64::try_from(num_sidecars).map_err(|e| {
            KernelError::checkpoint_write(format!("num_sidecars {num_sidecars} exceeds i64: {e}"))
        })?;
        let reconciled = state.actions_count();
        let num_actions = reconciled
            .checked_add(num_sidecars)
            .and_then(|count| count.checked_add(num_checkpoint_metadata_actions))
            .ok_or_else(|| {
                KernelError::checkpoint_write(format!(
                    "checkpoint action count overflowed i64: reconciled={reconciled}, \
                     num_sidecars={num_sidecars}, \
                     checkpointMetadata={num_checkpoint_metadata_actions}"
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
    /// Root metadata and embedded actions for UUID-named V2 checkpoints with sidecars.
    pub(crate) v2_checkpoint: Option<LastCheckpointV2>,
    /// Retained Remove actions selected by reconciliation.
    pub(crate) num_remove_files: u64,
    /// Actual sidecar files written, excluding the main checkpoint file.
    pub(crate) num_sidecars: u64,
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

/// Default value for [`V2CheckpointConfig::WithSidecar::file_actions_per_sidecar_hint`].
/// It's the suggested upper bound of file actions (`add` and `remove`) per sidecar file when
/// the caller does not provide an explicit hint.
pub const DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT: usize = 50_000;

/// Specifies the checkpoint format and behavior.
#[derive(Debug)]
pub enum CheckpointSpec {
    /// Write V2 only when the table supports `v2Checkpoint` and sets `delta.checkpointPolicy`
    /// to `v2`. Otherwise write V1 and ignore the V2 options.
    UseCheckpointPolicy(V2CheckpointOptions),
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

impl Default for CheckpointSpec {
    fn default() -> Self {
        Self::UseCheckpointPolicy(V2CheckpointOptions::default())
    }
}

/// Options for V2 output when the table policy selects V2.
#[derive(Debug, Clone, Default)]
pub struct V2CheckpointOptions {
    /// Keep file actions inline by default. Set this to split them into Parquet sidecars.
    pub sidecars: Option<SidecarOptions>,
}

impl V2CheckpointOptions {
    /// Enable sidecars with a target number of file actions per sidecar.
    /// Pass `None` for the [default target](DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT).
    pub fn with_sidecars(file_actions_per_sidecar_hint: Option<NonZeroUsize>) -> Self {
        Self {
            sidecars: Some(SidecarOptions {
                file_actions_per_sidecar_hint,
            }),
        }
    }
}

/// Controls how the writer splits Add and Remove actions across Parquet files.
#[derive(Debug, Clone, Default)]
pub struct SidecarOptions {
    /// Target file actions per sidecar. An indivisible batch can exceed this target.
    /// `None` uses [the default](DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT) of 50,000.
    pub file_actions_per_sidecar_hint: Option<NonZeroUsize>,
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
        Self::try_new_for_format(snapshot, engine, is_v2)
    }

    pub(crate) fn try_new_for_format(
        snapshot: SnapshotRef,
        engine: &dyn Engine,
        is_v2: bool,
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
            schema_context,
            read_schema,
        })
    }

    /// Returns the URL where the checkpoint file should be written.
    ///
    /// This method generates the checkpoint path based on the table's root and the version
    /// of the underlying snapshot being checkpointed. The resulting path follows the classic
    /// Delta checkpoint naming convention (where the version is zero-padded to 20 digits):
    ///
    /// `<table_root>/<version>.checkpoint.parquet`
    ///
    /// For example, if the table root is `s3://bucket/path` and the version is `10`,
    /// the checkpoint path will be: `s3://bucket/path/00000000000000000010.checkpoint.parquet`
    pub fn checkpoint_path(&self) -> KernelResult<Url> {
        ParsedLogPath::new_classic_parquet_checkpoint(
            self.snapshot.table_root(),
            self.snapshot.version(),
        )
        .map(|parsed| parsed.location)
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
    pub fn finalize(
        self,
        engine: &dyn Engine,
        last_checkpoint_stats: &LastCheckpointHintStats,
    ) -> KernelResult<()> {
        self.write_last_checkpoint(engine, last_checkpoint_stats, None /* v2_checkpoint */)
    }

    /// Publishes the hint unless the snapshot already observed a newer checkpoint.
    pub(crate) fn write_last_checkpoint(
        self,
        engine: &dyn Engine,
        last_checkpoint_stats: &LastCheckpointHintStats,
        v2_checkpoint: Option<LastCheckpointV2>,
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

        let last_checkpoint_path = LastCheckpointHint::path(&self.snapshot.log_segment().log_root)?;
        // LAST_CHECKPOINT_SCHEMA describes the flat hint used for classic roots.
        if let Some(v2_checkpoint) = v2_checkpoint {
            let last_checkpoint_hint = LastCheckpointHint::from_parts(
                checkpoint_version,
                last_checkpoint_stats.num_actions,
                None, /* parts */
                Some(last_checkpoint_stats.size_in_bytes),
                Some(last_checkpoint_stats.num_of_add_files),
                None, /* checkpoint_schema */
                None, /* checksum */
                None, /* tags */
                Some(v2_checkpoint),
            )?;
            let serialized_hint = serde_json::to_vec(&last_checkpoint_hint).map_err(|error| {
                KernelError::checkpoint_write(format!(
                    "Failed to serialize _last_checkpoint: {error}"
                ))
            })?;
            engine.storage_handler().put(
                &last_checkpoint_path,
                serialized_hint.into(),
                true, /* overwrite */
            )?;
        } else {
            let last_checkpoint_data = create_last_checkpoint_data(
                engine,
                self.version,
                last_checkpoint_stats.num_actions,
                last_checkpoint_stats.num_of_add_files,
                last_checkpoint_stats.size_in_bytes,
            )?;
            let last_checkpoint_batch =
                FilteredEngineData::with_all_rows_selected(last_checkpoint_data);
            engine.json_handler().write_json_file(
                &last_checkpoint_path,
                Box::new(std::iter::once(Ok(last_checkpoint_batch))),
                true, /* overwrite */
            )?;
        }
        Ok(())
    }

    pub(crate) fn write_v2_checkpoint_with_sidecars(
        &self,
        engine: &dyn Engine,
        file_actions_per_sidecar_hint: usize,
        metrics: CheckpointMetrics,
    ) -> KernelResult<WrittenCheckpointInfo> {
        // TODO(#4736): Support opt-in UUID Parquet roots so connectors can get sidecar
        // statistics from _last_checkpoint without opening the checkpoint root.
        let checkpoint_root_path = ParsedLogPath::new_classic_parquet_checkpoint(
            self.snapshot.table_root(),
            self.snapshot.version(),
        )?;
        self.write_sidecar_checkpoint_at(
            engine,
            file_actions_per_sidecar_hint,
            metrics,
            checkpoint_root_path,
        )
    }

    fn write_sidecar_checkpoint_at(
        &self,
        engine: &dyn Engine,
        file_actions_per_sidecar_hint: usize,
        metrics: CheckpointMetrics,
        checkpoint_root_path: ParsedLogPath<Url>,
    ) -> KernelResult<WrittenCheckpointInfo> {
        let (data_iter, output_schema) = self.sidecar_checkpoint_data(engine, metrics.clone())?;
        let root_parts = self.write_sidecars(
            engine,
            file_actions_per_sidecar_hint,
            data_iter,
            output_schema.clone(),
            &metrics,
        )?;
        self.write_checkpoint_root(
            engine,
            output_schema,
            root_parts,
            &metrics,
            checkpoint_root_path,
        )
    }

    /// Writes the selected format with all file actions inline.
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
        let main_size = metrics.write_parquet_file(
            engine.parquet_handler().as_ref(),
            checkpoint_path.clone(),
            Box::new(lazy_data),
            false,
        )?;

        let file_meta = verify_written_file(engine, &checkpoint_path, main_size, &metrics)?;
        build_written_checkpoint_info(
            file_meta, state, 0, /* sidecar_sizes_sum */
            0, /* num_sidecars */
            0, /* num_checkpoint_metadata_actions */
        )
    }

    /// Returns the reconciled action stream and its output schema. For V2 checkpoints, the
    /// stream ends with a `checkpointMetadata` action.
    fn checkpoint_data_with_schema(
        &self,
        engine: &dyn Engine,
        metrics: CheckpointMetrics,
    ) -> KernelResult<(ActionReconciliationIterator, SchemaRef)> {
        let (actions, output_schema) = self.reconcile_checkpoint_actions(engine, metrics)?;
        let checkpoint_metadata = self.schema_context.is_v2.then(|| {
            let metadata = CheckpointMetadata::new(self.version, /* tags */ None);
            Self::create_checkpoint_metadata_batch(engine, &output_schema, metadata)
        });

        Ok((
            ActionReconciliationIterator::new(Box::new(actions.chain(checkpoint_metadata))),
            output_schema,
        ))
    }

    /// The sidecar stream excludes checkpointMetadata because the root writer needs the final
    /// sidecar sizes before it can create that row.
    fn sidecar_checkpoint_data(
        &self,
        engine: &dyn Engine,
        metrics: CheckpointMetrics,
    ) -> KernelResult<(ActionReconciliationIterator, SchemaRef)> {
        let (actions, schema) = self.reconcile_checkpoint_actions(engine, metrics)?;
        Ok((ActionReconciliationIterator::new(Box::new(actions)), schema))
    }

    /// Filters out superseded and expired actions across batches and transforms the remaining
    /// actions to match the checkpoint output schema.
    fn reconcile_checkpoint_actions(
        &self,
        engine: &dyn Engine,
        metrics: CheckpointMetrics,
    ) -> KernelResult<(
        impl KernelResultIterator<ActionReconciliationBatch> + use<>,
        SchemaRef,
    )> {
        let actions = self.snapshot.log_segment().read_actions_for_checkpoint(
            engine,
            self.read_schema.clone(),
            metrics.clone(),
        )?;
        let mut processor = ActionReconciliationProcessor::new(
            self.deleted_file_retention_timestamp()?,
            self.get_transaction_expiration_timestamp()?,
            self.snapshot.table_configuration().dv_normalization_root(),
        );
        let reconciliation_metrics = metrics.clone();
        let mut checkpoint_data = actions
            .map(move |batch| {
                let batch = batch?;
                let _timer = reconciliation_metrics.start(CheckpointPhase::Reconciliation);
                processor.process_actions_batch(batch)
            })
            .filter_ok(HasSelectionVector::has_selected_rows);

        let context = &self.schema_context;
        let (stats_schema, buffered) = if context.stats_config.write_stats_as_struct
            && self.snapshot.table_configuration().has_collations_feature()
        {
            collation_stats::checkpoint_stats_schema(
                &self.snapshot,
                context.stats_schema.clone(),
                &mut checkpoint_data,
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

        Ok((transformed, output_schema))
    }

    /// Writes Adds and Removes to sidecars and buffers non-file actions for the checkpoint root.
    fn write_sidecars(
        &self,
        engine: &dyn Engine,
        file_actions_per_sidecar_hint: usize,
        data_iter: ActionReconciliationIterator,
        output_schema: SchemaRef,
        metrics: &CheckpointMetrics,
    ) -> KernelResult<CheckpointRootParts> {
        let iter_state = data_iter.state();
        let splitter = SidecarSplitter::new_mut_shared(
            data_iter,
            engine.evaluation_handler().as_ref(),
            output_schema,
            metrics.clone(),
        )?;

        let mut sidecar_metadata = Vec::new();
        loop {
            if let Some(entry) = write_single_sidecar(
                engine,
                &splitter,
                file_actions_per_sidecar_hint,
                self.snapshot.table_root(),
                self.snapshot.version(),
                metrics,
            )? {
                sidecar_metadata.push(entry);
            }
            let is_exhausted = splitter
                .lock()
                .map_err(|e| {
                    KernelError::internal_error(format!("sidecar splitter lock poisoned: {e}"))
                })?
                .is_exhausted();
            if is_exhausted {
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
        let (sidecar_file_schema, non_file_action_batches) = splitter.into_parts();
        Ok(CheckpointRootParts {
            sidecar_file_schema,
            sidecar_metadata,
            non_file_action_batches,
            iter_state,
        })
    }

    /// Writes the checkpoint root with the buffered non-file actions and one reference per sidecar.
    fn write_checkpoint_root(
        &self,
        engine: &dyn Engine,
        output_schema: SchemaRef,
        root_parts: CheckpointRootParts,
        metrics: &CheckpointMetrics,
        checkpoint_root_path: ParsedLogPath<Url>,
    ) -> KernelResult<WrittenCheckpointInfo> {
        let CheckpointRootParts {
            sidecar_metadata,
            mut non_file_action_batches,
            sidecar_file_schema,
            iter_state,
        } = root_parts;
        let sidecar_sizes_sum = sidecar_metadata
            .iter()
            .try_fold(0u64, |acc, (_, m)| acc.checked_add(m.size))
            .ok_or_else(|| KernelError::internal_error("sidecar sizes sum overflowed u64"))?;
        let checkpoint_metadata = CheckpointMetadata::with_sidecar_tags(
            self.version,
            iter_state.add_actions_count(),
            iter_state.remove_actions_count(),
            sidecar_sizes_sum,
            sidecar_schema_tag(&sidecar_file_schema)?,
        )?;
        let sidecar_batch = create_sidecar_action_batch(engine, &output_schema, &sidecar_metadata)?;

        // Kernel and Delta Spark interpret v2Checkpoint as a UUID root. Including it for a
        // classic filename would make both readers ignore the entire hint, including totals.
        // Skip collecting both lists for classic roots and publish the existing flat hint.
        let hint_actions =
            if checkpoint_root_path.file_type == path::LogPathFileType::UuidCheckpoint {
                Some((
                    LastCheckpointV2::collect_sidecars(sidecar_batch.as_deref())?,
                    LastCheckpointV2::collect_non_file_actions(
                        &non_file_action_batches,
                        &checkpoint_metadata,
                    )?,
                ))
            } else {
                None
            };
        let metadata_batch =
            Self::create_checkpoint_metadata_batch(engine, &output_schema, checkpoint_metadata)?;
        non_file_action_batches.push(metadata_batch.filtered_data.apply_selection_vector()?);

        // Write main checkpoint file: non-file actions + sidecar references
        let main_data: Box<dyn KernelResultIterator<Box<dyn EngineData>>> = Box::new(
            non_file_action_batches
                .into_iter()
                .chain(sidecar_batch)
                .map(Ok),
        );
        let main_size = metrics.write_parquet_file(
            engine.parquet_handler().as_ref(),
            checkpoint_root_path.location.clone(),
            main_data,
            false,
        )?;

        let file_meta =
            verify_written_file(engine, &checkpoint_root_path.location, main_size, metrics)?;
        let mut checkpoint_info = build_written_checkpoint_info(
            file_meta,
            iter_state,
            sidecar_sizes_sum,
            sidecar_metadata.len() as u64,
            metadata_batch.actions_count,
        )?;
        if let Some((sidecar_files, non_file_actions)) = hint_actions {
            checkpoint_info.v2_checkpoint = Some(LastCheckpointV2::from_parts(
                checkpoint_root_path.filename,
                Some(checkpoint_info.file_meta.size_as_i64()?),
                Some(checkpoint_info.file_meta.last_modified),
                sidecar_files,
                non_file_actions,
            ));
        }
        Ok(checkpoint_info)
    }

    /// Wraps the supplied [`CheckpointMetadata`] action in a single selected row using the
    /// checkpoint output schema. All other action columns are null. This batch bypasses the
    /// stats transform because it contains no Add actions.
    fn create_checkpoint_metadata_batch(
        engine: &dyn Engine,
        schema: &SchemaRef,
        metadata: CheckpointMetadata,
    ) -> KernelResult<ActionReconciliationBatch> {
        let checkpoint_metadata_value: Scalar = metadata.into();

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
/// - `size_in_bytes`: Size of the checkpoint file in bytes
///
/// # Returns
/// A new [`EngineData`] batch with the `_last_checkpoint` fields:
/// - `version` (i64, required): Table version number
/// - `size` (i64, required): Total actions count
/// - `parts` (i64, optional): Always None for single-file checkpoints
/// - `sizeInBytes` (i64, optional): Size of checkpoint file in bytes
/// - `numOfAddFiles` (i64, optional): Number of Add actions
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
) -> KernelResult<Box<dyn EngineData>> {
    engine.evaluation_handler().create_many(
        LAST_CHECKPOINT_SCHEMA.clone(),
        vec![vec![
            version.into(),
            actions_counter.into(),
            None::<i64>.into(), // parts = None since we only support single-part checkpoints
            size_in_bytes.into(),
            add_actions_counter.into(),
        ]],
    )
}

/// Inputs to the checkpoint root writer after the sidecar writer drains the action stream.
struct CheckpointRootParts {
    sidecar_file_schema: SchemaRef,
    sidecar_metadata: Vec<(String, FileMeta)>,
    non_file_action_batches: Vec<Box<dyn EngineData>>,
    iter_state: Arc<ActionReconciliationIteratorState>,
}

/// Writes one sidecar file. Returns `None` if the splitter yielded no rows for this sidecar.
fn write_single_sidecar(
    engine: &dyn Engine,
    splitter: &Arc<Mutex<SidecarSplitter>>,
    file_actions_per_sidecar_hint: usize,
    table_root: &Url,
    version: Version,
    metrics: &CheckpointMetrics,
) -> KernelResult<Option<(String, FileMeta)>> {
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
    Ok(Some((filename, meta)))
}

/// Verifies that the size the parquet writer reported matches the size the storage layer reports
/// via `head`, guarding against a truncated or partially-written file. `path` names the file in
/// the error message.
fn verify_written_size(path: &Url, written_size: u64, observed_size: u64) -> KernelResult<()> {
    if written_size != observed_size {
        return Err(KernelError::generic(format!(
            "parquet file size mismatch at {path}: writer reported {written_size} bytes, \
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

/// Match Delta Spark's default checkpointSchema.writeThresholdLength in UTF-16 code units.
const MAX_SIDECAR_SCHEMA_LENGTH: usize = 20_000;

/// Structured stats repeat wide schemas in minValues, maxValues and nullCount. Omit large
/// schema tags so readers can discover the schema from a sidecar footer instead.
fn sidecar_schema_tag(schema: &StructType) -> KernelResult<Option<String>> {
    let json = serde_json::to_string(schema).map_err(|e| {
        KernelError::checkpoint_write(format!(
            "failed to serialize {SIDECAR_FILE_SCHEMA_TAG} tag: {e}"
        ))
    })?;
    Ok((json.encode_utf16().count() <= MAX_SIDECAR_SCHEMA_LENGTH).then_some(json))
}

fn build_written_checkpoint_info(
    file_meta: FileMeta,
    state: Arc<ActionReconciliationIteratorState>,
    sidecar_sizes_sum: u64,
    num_sidecars: u64,
    num_checkpoint_metadata_actions: i64,
) -> KernelResult<WrittenCheckpointInfo> {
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
    let last_checkpoint_stats =
        LastCheckpointHintStats::from_reconciliation_state_with_checkpoint_metadata(
            state,
            total_size_in_bytes,
            num_sidecars,
            num_checkpoint_metadata_actions,
        )?;
    Ok(WrittenCheckpointInfo {
        file_meta,
        last_checkpoint_stats,
        v2_checkpoint: None,
        num_remove_files,
        num_sidecars,
    })
}
