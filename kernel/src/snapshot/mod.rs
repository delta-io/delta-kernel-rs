//! In-memory representation of snapshots of tables (snapshot is a table at given point in time, it
//! has schema etc.)

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
#[cfg(feature = "declarative-plans")]
use std::sync::Mutex;
#[cfg(any(feature = "adaptive-metadata-in-dev", feature = "declarative-plans"))]
use std::sync::OnceLock;
use std::time::Instant;

use delta_kernel_derive::internal_api;
use tracing::{debug, error, info, instrument, trace, warn};
use url::Url;

#[cfg(feature = "declarative-plans")]
use crate::FileMeta;
use crate::action_reconciliation::calculate_transaction_expiration_timestamp;
#[cfg(feature = "declarative-plans")]
use crate::action_reconciliation::checkpoint_info::CheckpointResolveResult;
#[cfg(feature = "declarative-plans")]
use crate::action_reconciliation::plan::action_set::ActionSet;
#[cfg(feature = "declarative-plans")]
use crate::action_reconciliation::plan::{MetadataPlanner, VERSION};
use crate::actions::set_transaction::SetTransactionScanner;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::visitors::SetTransactionMap;
#[cfg(feature = "declarative-plans")]
use crate::actions::{ADD_NAME, REMOVE_NAME};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::{CheckpointAction, LastManifestCommit};
use crate::actions::{DomainMetadata, INTERNAL_DOMAIN_PREFIX, LOG_DOMAIN_METADATA_SCHEMA};
#[cfg(feature = "declarative-plans")]
use crate::checkpoint::CheckpointInfo;
use crate::checkpoint::{
    CheckpointSpec, CheckpointWriter, DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT,
    SelectedCheckpointType, V2CheckpointConfig, ensure_standalone_checkpoint_supported,
};
use crate::clustering::{CLUSTERING_DOMAIN_NAME, ClusteringColumnInfo, parse_clustering_columns};
#[cfg(feature = "declarative-cdf-in-dev")]
use crate::commit_range::TableState;
use crate::committer::{Committer, PublishMetadata};
use crate::crc::{
    Crc, CrcDelta, DomainMetadataState, FileSizeHistogram, FileStats, SetTransactionState,
    try_write_crc_file,
};
use crate::expressions::ColumnName;
#[cfg(feature = "declarative-plans")]
use crate::expressions::lit;
use crate::incremental_scan::IncrementalScanBuilder;
use crate::log_replay::ActionsBatch;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::log_segment::{CheckpointReadOptions, LastManifestCommitResolution};
use crate::log_segment::{
    DomainMetadataMap, LogSegment, PmResolution, scan_domain_metadata_actions,
};
use crate::metrics::events::{
    CHECKSUM_WRITE_SPAN, DOMAIN_METADATA_LOADED_SPAN, SET_TRANSACTION_LOADED_SPAN,
};
#[cfg(feature = "declarative-plans")]
use crate::metrics::{CheckpointMetrics, CheckpointSource};
use crate::metrics::{
    CheckpointWriteMode, CheckpointWriteOutcome, ChecksumWriteOutcome, ChecksumWriteResolutionMode,
    MetricId, PublishOutcome, PublishPhaseOutcome, SnapshotLoadMetricContext,
    emit_protocol_metadata_load, emit_protocol_metadata_load_failure,
};
use crate::path::ParsedLogPath;
#[cfg(feature = "declarative-plans")]
use crate::plans::ir::nodes::WriteJson;
#[cfg(feature = "declarative-plans")]
use crate::plans::{PlanBuilder, PlanExecutorExt};
use crate::row_tracking::{ROW_TRACKING_DOMAIN_NAME, parse_row_tracking_high_water_mark};
use crate::scan::ScanBuilder;
#[cfg(feature = "declarative-plans")]
use crate::scan::StatsOptions;
use crate::schema::{GeneratedColumn, SchemaRef};
use crate::table_configuration::{InCommitTimestampEnablement, TableConfiguration};
use crate::table_features::{Operation, TableFeature, physical_to_logical_column_name_and_type};
#[cfg(feature = "check-constraints-in-dev")]
use crate::table_properties::CheckConstraint;
#[cfg(feature = "declarative-plans")]
use crate::table_properties::{CHECKPOINT_RETENTION_DURATION, LOG_RETENTION_DURATION};
use crate::table_properties::{MIN_READER_VERSION, MIN_WRITER_VERSION, TableProperties};
use crate::transaction::{UpdateTableOperation, UpdateTableTransactionBuilder};
use crate::utils::require;
use crate::{
    DeltaError, Engine, Error, KernelError, KernelResult, KernelResultIterator,
    LogCompactionWriter, Result, Version,
};

#[cfg(all(test, feature = "adaptive-metadata-in-dev"))]
mod adaptive_metadata_tests;
mod builder;
#[cfg(test)]
mod cancellation_tests;
#[cfg(test)]
mod crc_write_tests;
mod hint;
mod incremental;
mod reader;
mod snapshot_crc;
#[cfg(test)]
mod tracing_tests;
#[doc(hidden)]
pub use builder::{FromSnapshot, FromTableRoot};
pub use builder::{IncrementalReplay, IncrementalSnapshotBuilder, SnapshotBuilder};
#[allow(unused_imports)]
#[internal_api]
pub(crate) use hint::{PublicationWatermark, SnapshotHint, SnapshotHintFreshness};
pub use reader::SnapshotReader;
use snapshot_crc::SnapshotCrc;

pub use crate::error::SnapshotHintError;
pub use crate::log_segment::LogSegmentStats;

/// A shared, thread-safe reference to a [`Snapshot`].
pub type SnapshotRef = Arc<Snapshot>;

/// Result of attempting to write a version checksum (CRC) file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksumWriteResult {
    /// A CRC file already exists at this version. Per the Delta protocol, writers MUST NOT
    /// overwrite existing version checksum files.
    AlreadyExists,
    /// The CRC file was successfully written to storage.
    Written,
}

/// Result of attempting to write a checkpoint file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointWriteResult {
    /// A checkpoint already exists at this version.
    AlreadyExists,
    /// The checkpoint was successfully written to storage.
    Written,
}

// TODO expose methods for accessing the files of a table (with file pruning).
/// In-memory representation of a specific snapshot of a Delta table. While a `DeltaTable` exists
/// throughout time, `Snapshot`s represent a view of a table at a specific point in time; they
/// have a defined schema (which may change over time for any given table), specific version, and
/// frozen log segment.
///
/// See the [snapshot management guide] for construction and refresh workflows.
///
/// [snapshot management guide]: https://docs.delta.io/kernel/rust/reading/time_travel.html
pub struct Snapshot {
    span: tracing::Span,
    log_segment: LogSegment,
    table_configuration: TableConfiguration,
    /// The newest CRC resolved at construction, kept so later queries and CRC writes reuse it
    /// instead of re-reading from disk. Queried via [`Snapshot::crc_at_version`] (authoritative,
    /// zero-I/O) or [`Snapshot::base_crc`] (possibly stale). See [`SnapshotCrc`].
    crc: SnapshotCrc,
    /// Best-effort "confirmed latest at build time" flag. See [`Snapshot::built_as_latest`].
    built_as_latest: bool,
    /// Whether the last applicable incremental build requested ignoring new checkpoints.
    skipped_new_checkpoints: bool,
    /// The selected checkpoint's type from a snapshot hint, the checkpoint writer, or the snapshot
    /// an incremental update advanced. Used only when naming and protocol do not decide it, and
    /// replaced by discovery once the checkpoint is read.
    retained_checkpoint_type: Option<SelectedCheckpointType>,
    /// Complete state for the frozen segment. Shared with scan plans; failed reads are not cached.
    #[cfg(feature = "declarative-plans")]
    checkpoint_info: OnceLock<Option<Arc<CheckpointInfo>>>,
    #[cfg(feature = "declarative-plans")]
    checkpoint_info_init: Mutex<()>,
    /// This snapshot's latest AMT `checkpoint` action (see
    /// [`Snapshot::latest_checkpoint_action`]), filled at build time when P&M replay or the
    /// committing transaction captured it, else on the first successful lookup (a failed
    /// lookup is not cached and is retried). `None` means the table has no checkpoint action
    /// at this version (a classic non-AMT table, or an AMT table that has none yet).
    ///
    /// Safe to memoize: the snapshot's `log_segment` is frozen and Delta log files are immutable,
    /// so the resolved action cannot change for this snapshot. A checkpoint written later belongs
    /// to a new snapshot's segment, not this one. Behind an [`Arc`] so repeated calls clone
    /// only the pointer, not the action's inline transaction and domain-metadata vectors.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    checkpoint_action: OnceLock<Option<Arc<CheckpointAction>>>,
    /// This snapshot's `lastManifestCommit`, resolved during build or on first access
    /// (see [`LastManifestCommitResolution`]). Safe to cache like [`Self::checkpoint_action`].
    #[cfg(feature = "adaptive-metadata-in-dev")]
    last_manifest_commit: OnceLock<Option<LastManifestCommit>>,
}

impl PartialEq for Snapshot {
    // Content equality excludes build metadata that does not change the table state.
    fn eq(&self, other: &Self) -> bool {
        self.log_segment == other.log_segment
            && self.table_configuration == other.table_configuration
    }
}

impl Eq for Snapshot {}

impl Drop for Snapshot {
    fn drop(&mut self) {
        trace!("Dropping snapshot");
    }
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("path", &self.log_segment.log_root.as_str())
            .field("version", &self.version())
            .field("metadata", &self.table_configuration().metadata())
            .field("log_segment", &self.log_segment)
            .field("skipped_new_checkpoints", &self.skipped_new_checkpoints)
            .finish()
    }
}

/// Build a [`KernelError::ChecksumWriteUnsupported`] for a resolution root that could not yield a
/// writable CRC. `reason` completes the sentence "Cannot resolve a CRC to write: ...".
fn unresolved_crc(reason: &str) -> Error {
    KernelError::ChecksumWriteUnsupported(format!("Cannot resolve a CRC to write: {reason}")).into()
}

/// Table configuration, validated [`SnapshotCrc`], and (under AMT) checkpoint-action resolution
/// produced by the P&M resolution step, ready to build a [`Snapshot`].
struct PreparedSnapshot {
    table_configuration: TableConfiguration,
    crc: SnapshotCrc,
    #[cfg(feature = "adaptive-metadata-in-dev")]
    captured_checkpoint_action: Option<Arc<CheckpointAction>>,
    #[cfg(feature = "adaptive-metadata-in-dev")]
    last_manifest_commit: LastManifestCommitResolution,
}

impl Snapshot {
    // ============================================================================
    // Construction entry points
    // ============================================================================

    /// Create a new [`SnapshotBuilder`] to build a new [`Snapshot`] for a given table root. If you
    /// instead have an existing [`Snapshot`] you would like to do minimal work to update, consider
    /// using [`Snapshot::builder_from`] instead.
    pub fn builder_for(table_root: impl AsRef<str>) -> SnapshotBuilder {
        SnapshotBuilder::new_for(table_root)
    }

    /// Create a new [`IncrementalSnapshotBuilder`] to incrementally update an existing [`Snapshot`]
    /// to a more recent version.
    ///
    /// If a snapshot hint omitted original commits in favor of compaction commits, building from
    /// that snapshot returns [`KernelError::OriginalCommitsUnavailable`] unless the same
    /// version is explicitly requested. This also applies to a refresh without a target
    /// version, even if the table has not changed. Load a fresh snapshot with
    /// [`Self::builder_for`] to refresh it.
    pub fn builder_from(existing_snapshot: SnapshotRef) -> IncrementalSnapshotBuilder {
        SnapshotBuilder::new_from(existing_snapshot)
    }

    /// Creates a reader for metadata getters that may access storage.
    ///
    /// Getters run synchronously and may block on I/O. The reader uses the supplied engine's
    /// normal behavior unless configured with a cancellation token; it does not inherit the
    /// snapshot builder's token. Creating the reader does not issue I/O.
    pub fn reader(&self) -> SnapshotReader<'_> {
        SnapshotReader::new(self)
    }

    // ============================================================================
    // Internal constructors
    // ============================================================================

    /// Create a new [`Snapshot`] from a [`LogSegment`] and [`TableConfiguration`].
    #[internal_api]
    #[allow(unused)]
    pub(crate) fn new(
        log_segment: LogSegment,
        table_configuration: TableConfiguration,
    ) -> Result<Self> {
        Self::new_with_crc(
            log_segment,
            table_configuration,
            None,  /* crc */
            false, /* built_as_latest */
            false, /* skipped_new_checkpoints */
        )
    }

    /// Internal constructor that accepts an explicit pre-resolved CRC.
    ///
    /// `built_as_latest` records whether the build confirmed this is the latest version
    /// (best-effort). See [`Snapshot::built_as_latest`]. `skipped_new_checkpoints` records the last
    /// applicable incremental build's checkpoint policy.
    pub(crate) fn new_with_crc(
        log_segment: LogSegment,
        table_configuration: TableConfiguration,
        crc: Option<Arc<Crc>>,
        built_as_latest: bool,
        skipped_new_checkpoints: bool,
    ) -> Result<Self> {
        let crc = Self::validate_configuration_and_crc(&log_segment, &table_configuration, crc)?;
        Ok(Self::new_with_validated_crc(
            log_segment,
            table_configuration,
            crc,
            built_as_latest,
            skipped_new_checkpoints,
            // No replay ran on this path, so the checkpoint action is resolved on demand, as is
            // `lastManifestCommit` without a CRC at this version.
            #[cfg(feature = "adaptive-metadata-in-dev")]
            None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            LastManifestCommitResolution::Unresolved,
        ))
    }

    fn validate_configuration_and_crc(
        log_segment: &LogSegment,
        table_configuration: &TableConfiguration,
        crc: Option<Arc<Crc>>,
    ) -> Result<SnapshotCrc> {
        table_configuration.ensure_operation_supported(Operation::SnapshotLoad)?;
        require!(
            !table_configuration.is_feature_supported(&TableFeature::AdaptiveMetadataPreview)
                || log_segment.has_complete_original_commits(),
            KernelError::unsupported("compaction-only hints for adaptive metadata tables").into()
        );
        let validated = SnapshotCrc::try_new(
            crc,
            table_configuration.version(),
            log_segment.checkpoint_version,
        )?;
        // CRC replay cannot see file changes that a commit records only in the adaptive metadata
        // tree, so a load-only table never keeps a CRC.
        if table_configuration.ensure_no_load_only_features().is_err() {
            return Ok(SnapshotCrc::try_new(
                None,
                table_configuration.version(),
                log_segment.checkpoint_version,
            )?);
        }
        Ok(validated)
    }

    /// `captured_checkpoint_action` is the latest checkpoint action when the build already has it
    /// in hand; `None` means not captured, not known absent. A captured action is trusted as is,
    /// without checking it against `lastManifestCommit`.
    /// `last_manifest_commit` is how the build resolved `lastManifestCommit` without the CRC. A CRC
    /// at the snapshot version takes precedence, since it records the value authoritatively,
    /// including its absence.
    fn new_with_validated_crc(
        log_segment: LogSegment,
        table_configuration: TableConfiguration,
        crc: SnapshotCrc,
        built_as_latest: bool,
        skipped_new_checkpoints: bool,
        #[cfg(feature = "adaptive-metadata-in-dev")] captured_checkpoint_action: Option<
            Arc<CheckpointAction>,
        >,
        #[cfg(feature = "adaptive-metadata-in-dev")]
        last_manifest_commit: LastManifestCommitResolution,
    ) -> Self {
        let span = tracing::info_span!(
            parent: tracing::Span::none(),
            "snap",
            path = %table_configuration.table_root(),
            version = table_configuration.version(),
        );
        info!(parent: &span, "Created snapshot");
        #[cfg(feature = "adaptive-metadata-in-dev")]
        let last_manifest_commit = match (crc.at_version(), last_manifest_commit) {
            (Some(crc), _) => OnceLock::from(crc.last_manifest_commit_opt.clone()),
            (None, LastManifestCommitResolution::Resolved(resolved)) => OnceLock::from(resolved),
            (None, LastManifestCommitResolution::Unresolved) => OnceLock::new(),
        };
        Self {
            span,
            log_segment,
            table_configuration,
            crc,
            built_as_latest,
            skipped_new_checkpoints,
            retained_checkpoint_type: None,
            #[cfg(feature = "declarative-plans")]
            checkpoint_info: OnceLock::new(),
            #[cfg(feature = "declarative-plans")]
            checkpoint_info_init: Mutex::new(()),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_action: match captured_checkpoint_action {
                Some(action) => OnceLock::from(Some(action)),
                None => OnceLock::new(),
            },
            #[cfg(feature = "adaptive-metadata-in-dev")]
            last_manifest_commit,
        }
    }

    /// Returns only completed metadata, without waiting for or starting checkpoint discovery.
    #[cfg(feature = "declarative-plans")]
    pub(crate) fn cached_checkpoint_info(&self) -> Option<&Option<Arc<CheckpointInfo>>> {
        self.checkpoint_info.get()
    }

    /// Resolve checkpoint state once, without caching failures or holding an engine reference.
    #[cfg(feature = "declarative-plans")]
    pub(crate) fn checkpoint_info(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Option<Arc<CheckpointInfo>>> {
        self.checkpoint_info_with_metrics(engine)
            .map(|resolved| resolved.result)
            .transpose()
    }

    /// Resolve checkpoint state and retain metrics, including work performed before an error.
    #[cfg(feature = "declarative-plans")]
    pub(crate) fn checkpoint_info_with_metrics(
        &self,
        engine: &dyn Engine,
    ) -> Option<CheckpointResolveResult> {
        let start = Instant::now();
        let mut resolved = self.checkpoint_info_inner(engine)?;
        resolved.metrics.info = resolved.result.as_ref().ok().cloned();
        resolved.metrics.duration_ns =
            u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        Some(resolved)
    }

    #[cfg(feature = "declarative-plans")]
    fn checkpoint_info_inner(&self, engine: &dyn Engine) -> Option<CheckpointResolveResult> {
        let Some(version) = self.log_segment.checkpoint_version else {
            let _ = self.checkpoint_info.set(None);
            return None;
        };
        let mut metrics = CheckpointMetrics {
            version,
            ..Default::default()
        };
        if let Some(Some(cached)) = self.checkpoint_info.get() {
            metrics.source = Some(CheckpointSource::SnapshotCache);
            return Some(CheckpointResolveResult {
                result: Ok(cached.clone()),
                metrics,
            });
        }
        // Fallible OnceLock initialization is unstable on our MSRV. Serialize discovery so
        // concurrent callers share one result while errors leave initialization retryable.
        let _guard = self
            .checkpoint_info_init
            .lock()
            // A panicking initializer cannot publish partial state, so retry after poisoning.
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(Some(cached)) = self.checkpoint_info.get() {
            metrics.source = Some(CheckpointSource::SnapshotCache);
            return Some(CheckpointResolveResult {
                result: Ok(cached.clone()),
                metrics,
            });
        }
        let resolved = match engine.require_plan_executor() {
            Ok(executor) => CheckpointInfo::resolve(executor.as_ref(), self.log_segment())?,
            Err(error) => CheckpointResolveResult {
                result: Err(error),
                metrics,
            },
        };
        // Publish selected-checkpoint metadata only after every fallible operation succeeds.
        if let Ok(info) = &resolved.result {
            let _ = self.checkpoint_info.set(Some(info.clone()));
        }
        Some(resolved)
    }

    /// The latest AMT `checkpoint` action this snapshot covers, or `None` when the table has no
    /// checkpoint action at this version (a classic non-AMT table, or an AMT table that has none
    /// yet). Served from memory when the build captured it; otherwise read from the manifest
    /// commit that [`Self::last_manifest_commit`] names, so the log is never scanned.
    ///
    /// # Errors
    /// Returns an error if `lastManifestCommit` or the manifest commit cannot be read, or if the
    /// pointer and the log disagree. On an AMT-enabled snapshot, the pointer comes only from the
    /// CRC or the `commitInfo` at this version, so a snapshot with neither (a classic checkpoint
    /// without its commit) yields [`KernelError::MissingVersion`].
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) fn latest_checkpoint_action(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Option<Arc<CheckpointAction>>> {
        if !self.has_adaptive_metadata() {
            return Ok(None);
        }
        if let Some(cached) = self.checkpoint_action.get() {
            return Ok(cached.clone());
        }
        let found = match self.last_manifest_commit(engine)? {
            Some(pointer) => Some(Arc::new(
                self.log_segment
                    .read_last_checkpoint_action_from_pointer(engine, &pointer)?,
            )),
            None => None,
        };
        // A concurrent caller may win the race to fill the cell; both read the same commit.
        let _ = self.checkpoint_action.set(found.clone());
        Ok(found)
    }

    /// Reads this snapshot's log with `schema`, newest first, for log replay. For a table with an
    /// AMT `checkpoint` action (see [`Self::latest_checkpoint_action`]), that action stands in for
    /// the checkpoint and the commits at or below its version.
    pub(crate) fn read_log_actions(
        &self,
        engine: &dyn Engine,
        schema: SchemaRef,
    ) -> KernelResult<Box<dyn KernelResultIterator<ActionsBatch>>> {
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(checkpoint) = self.latest_checkpoint_action(engine)? {
            let result = self.log_segment.read_actions_with_checkpoint_action(
                engine,
                &checkpoint,
                self.table_root(),
                schema.clone(),
                schema,
                CheckpointReadOptions::default(),
                None,
            )?;
            return Ok(result.actions);
        }
        Ok(Box::new(self.log_segment.read_actions(engine, schema)?))
    }

    /// Create a new [`Snapshot`] from a freshly-listed [`LogSegment`]. Takes Protocol and Metadata
    /// from the latest on-disk CRC, advanced to the segment's end version when `incremental_replay`
    /// permits, or used to root Protocol and Metadata log replay otherwise. Falls back to full log
    /// replay when no CRC is present.
    fn try_new_from_log_segment(
        location: Url,
        log_segment: LogSegment,
        engine: &dyn Engine,
        metric_context: SnapshotLoadMetricContext,
        incremental_replay: IncrementalReplay,
        built_as_latest: bool,
    ) -> Result<Self> {
        let first_without_base = log_segment.first_commit_without_replay_base();
        #[cfg(not(feature = "adaptive-metadata-in-dev"))]
        if first_without_base.is_some() {
            return Err(KernelError::MissingVersion(0).into());
        }
        let PreparedSnapshot {
            table_configuration,
            crc,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            captured_checkpoint_action,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            last_manifest_commit,
        } = Self::prepare_new_from_log_segment(
            &location,
            &log_segment,
            engine,
            &metric_context,
            incremental_replay,
            built_as_latest,
        )?;

        let snapshot = Self::new_with_validated_crc(
            log_segment,
            table_configuration,
            crc,
            built_as_latest,
            false, /* skipped_new_checkpoints */
            #[cfg(feature = "adaptive-metadata-in-dev")]
            captured_checkpoint_action,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            last_manifest_commit,
        );
        // A manifest commit can contain the checkpoint even when there is no checkpoint file.
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(first) = first_without_base
            && !snapshot
                .latest_checkpoint_action(engine)?
                .is_some_and(|action| {
                    Version::try_from(action.version())
                        .is_ok_and(|v| (first - 1..=snapshot.version()).contains(&v))
                })
        {
            return Err(KernelError::MissingVersion(0).into());
        }
        Ok(snapshot)
    }

    #[instrument(name = "try_new_from_log_segment", skip_all, fields(path = %location, enable_call_frame, version = log_segment.end_version, operation_id = %metric_context.operation_id, correlation_id = metric_context.correlation_id.as_deref().unwrap_or(""), incremental_replay = ?incremental_replay, built_as_latest = built_as_latest))]
    fn prepare_new_from_log_segment(
        location: &Url,
        log_segment: &LogSegment,
        engine: &dyn Engine,
        metric_context: &SnapshotLoadMetricContext,
        incremental_replay: IncrementalReplay,
        built_as_latest: bool,
    ) -> Result<PreparedSnapshot> {
        Self::resolve_table_configuration_and_crc(
            location,
            log_segment,
            engine,
            metric_context,
            incremental_replay,
        )
        .inspect_err(|error| {
            error!(
                %error,
                ?location,
                ?log_segment,
                ?metric_context,
                ?incremental_replay,
                built_as_latest,
                "failed to construct snapshot from log segment"
            );
        })
    }

    fn resolve_table_configuration_and_crc(
        location: &Url,
        log_segment: &LogSegment,
        engine: &dyn Engine,
        metric_context: &SnapshotLoadMetricContext,
        incremental_replay: IncrementalReplay,
    ) -> Result<PreparedSnapshot> {
        let pm_start = std::time::Instant::now();

        // Step 1: read the latest on-disk CRC and, if usable, advance it to the end version
        //         (or use it as-is when already there) per `incremental_replay`.
        let base_crc = log_segment
            .read_latest_crc(engine, metric_context)
            .inspect_err(|_| {
                emit_protocol_metadata_load_failure(metric_context, pm_start.elapsed())
            })?;
        let crc_at_version = log_segment
            .try_build_crc_within_budget(engine, base_crc.as_ref(), incremental_replay)
            .inspect_err(|_| {
                emit_protocol_metadata_load_failure(metric_context, pm_start.elapsed())
            })?;

        // Step 2: P&M from that CRC, else log replay rooted at the base CRC, checkpoint, or
        //         first commit. The replay reports its own source (seeded vs full) and, under AMT,
        //         how it resolved the latest checkpoint action.
        let PmResolution {
            metadata,
            protocol,
            source,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            captured_checkpoint_action,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            last_manifest_commit,
        } = match &crc_at_version {
            Some((crc, crc_source)) => PmResolution::from_crc(crc, *crc_source),
            None => log_segment
                .read_protocol_metadata_opt(engine, base_crc.as_ref())
                .map_err(|error| match (&error, log_segment.checkpoint_version) {
                    (Error::Kernel(kernel_error), Some(checkpoint))
                        if matches!(
                            kernel_error.without_backtrace(),
                            KernelError::FileNotFound(_)
                        ) =>
                    {
                        Error::Delta(DeltaError::log_file_not_found(
                            log_segment.end_version,
                            checkpoint,
                            &log_segment.log_root,
                            Some(Box::new(error)),
                        ))
                    }
                    _ => error,
                })
                .inspect_err(|_| {
                    emit_protocol_metadata_load_failure(metric_context, pm_start.elapsed())
                })?,
        };

        // Fresh snapshot creation requires both Protocol and Metadata to be present.
        let fail = |e| {
            emit_protocol_metadata_load_failure(metric_context, pm_start.elapsed());
            Err(Error::Kernel(e))
        };
        let (metadata, protocol) = match (metadata, protocol) {
            (Some(metadata), Some(protocol)) => (metadata, protocol),
            _ if log_segment.first_commit_without_replay_base().is_some() => {
                return fail(KernelError::MissingVersion(0));
            }
            (None, Some(_)) => return fail(KernelError::MissingMetadata),
            (Some(_), None) => return fail(KernelError::MissingProtocol),
            (None, None) => return fail(KernelError::MissingMetadataAndProtocol),
        };
        emit_protocol_metadata_load(metric_context, source, pm_start.elapsed());
        debug!(
            ?source,
            base_crc_version = ?base_crc.as_ref().map(|crc| crc.version),
            crc_at_target = crc_at_version.is_some(),
            "Resolved snapshot protocol and metadata"
        );

        let table_configuration = TableConfiguration::try_new(
            metadata,
            protocol,
            location.clone(),
            log_segment.end_version,
        )?;

        let crc = crc_at_version.map(|(crc, _)| crc).or(base_crc);
        let crc = Self::validate_configuration_and_crc(log_segment, &table_configuration, crc)?;
        Ok(PreparedSnapshot {
            table_configuration,
            crc,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            captured_checkpoint_action,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            last_manifest_commit,
        })
    }

    /// Creates a new [`Snapshot`] representing the table state immediately after a commit.
    ///
    /// Appends the newly committed file to this snapshot's log segment and bumps the version,
    /// producing a post-commit snapshot without a full log replay from storage.
    ///
    /// `post_commit_config` must contain the exact protocol and metadata at the committed version,
    /// retaining the read snapshot's values for actions the commit did not emit. Only its version
    /// is advanced here.
    ///
    /// When `crc_delta` is provided and this snapshot has a CRC at its version, the delta advances
    /// that CRC to the committed version. Otherwise, any base CRC is carried forward unchanged
    /// and metadata reads replay the log as needed. CREATE TABLE handles CRC construction
    /// separately in `Transaction::into_committed`.
    ///
    /// `checkpoint_action` is the `checkpoint` action the commit wrote, if any; it becomes the
    /// post-commit snapshot's latest checkpoint action. Without one, the latest action is unchanged
    /// and this snapshot's resolved action, if any, carries forward.
    pub(crate) fn new_post_commit(
        &self,
        commit: ParsedLogPath,
        post_commit_config: &TableConfiguration,
        crc_delta: Option<CrcDelta>,
        #[cfg(feature = "adaptive-metadata-in-dev")] checkpoint_action: Option<CheckpointAction>,
    ) -> Result<Self> {
        require!(
            commit.is_commit(),
            Error::Kernel(KernelError::internal_error(format!(
                "Cannot create post-commit Snapshot. Log file is not a commit file. \
                Path: {}, Type: {:?}.",
                commit.location.location, commit.file_type
            )))
        );
        let read_version = self.version();
        let new_version = commit.version;
        require!(
            new_version == read_version.wrapping_add(1),
            Error::Kernel(KernelError::internal_error(format!(
                "Cannot create post-commit Snapshot. Log file version ({new_version}) does not \
                equal Snapshot version ({read_version}) + 1."
            )))
        );

        let new_table_configuration = post_commit_config.clone_at_version(new_version);

        let new_log_segment = self.log_segment.new_with_commit_appended(commit)?;

        // Without a delta, the committed lastManifestCommit must be resolved from the log.
        #[cfg(feature = "adaptive-metadata-in-dev")]
        let last_manifest_commit = crc_delta
            .as_ref()
            .map_or(LastManifestCommitResolution::Unresolved, |delta| {
                LastManifestCommitResolution::Resolved(delta.last_manifest_commit.clone())
            });

        // A delta advances an at-version CRC. Without a delta, or with a stale base,
        // the base CRC is carried forward unadvanced.
        let new_crc = match (self.crc_at_version(), crc_delta) {
            (Some(base), Some(delta)) => {
                Some(Arc::new(base.as_ref().clone().apply(delta, new_version)))
            }
            _ => self.base_crc().cloned(),
        };

        let new_crc = Self::validate_configuration_and_crc(
            &new_log_segment,
            &new_table_configuration,
            new_crc,
        )?;
        debug!(
            parent: &self.span,
            from_version = read_version,
            to_version = new_version,
            crc_version = ?new_crc.base().map(|crc| crc.version),
            "Constructed post-commit snapshot state"
        );
        // A successful commit means the post-commit snapshot is the latest version.
        Ok(Self::new_with_validated_crc(
            new_log_segment,
            new_table_configuration,
            new_crc,
            true, /* built_as_latest */
            self.skipped_new_checkpoints,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_action
                .map(Arc::new)
                .or_else(|| self.checkpoint_action.get().cloned().flatten()),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            last_manifest_commit,
        ))
    }

    // ============================================================================
    // Field accessors and state queries
    // ============================================================================

    /// Returns statistics for this snapshot's original commit files without I/O.
    ///
    /// Returns zero counts and bytes when a checkpoint covers the entire snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error if the total commit file size exceeds [`u64::MAX`].
    /// Returns [`KernelError::OriginalCommitsUnavailable`] if the hint omits original commits
    /// covered by compaction commits.
    pub fn log_segment_stats(&self) -> KernelResult<LogSegmentStats> {
        self.log_segment.stats()
    }

    /// Returns the selected checkpoint's type when it is known without I/O: from completed
    /// discovery, the Delta protocol's naming and feature rules, or the retained type.
    pub(crate) fn known_checkpoint_type(&self) -> Option<SelectedCheckpointType> {
        let root = self.log_segment.listed.checkpoint_parts.first()?;
        #[cfg(feature = "declarative-plans")]
        if let Some(Some(info)) = self.cached_checkpoint_info() {
            return Some(info.checkpoint_type());
        }
        // TODO(#4057): the retained type is not checked against the checkpoint until it is read.
        SelectedCheckpointType::from_naming_and_protocol(root, self.table_configuration.protocol())
            .or(self.retained_checkpoint_type)
    }

    /// The selected checkpoint's type if `checkpoint_parts` selects this snapshot's checkpoint
    /// files, so a snapshot derived from this one can keep it.
    pub(crate) fn checkpoint_type_for_parts(
        &self,
        checkpoint_parts: &[ParsedLogPath],
    ) -> Option<SelectedCheckpointType> {
        let ours = &self.log_segment.listed.checkpoint_parts;
        let same_files = checkpoint_parts
            .iter()
            .map(|part| &part.location)
            .eq(ours.iter().map(|part| &part.location));
        same_files.then(|| self.known_checkpoint_type()).flatten()
    }

    /// Captures retained snapshot state as an owned hint without engine I/O.
    ///
    /// The hint preserves whether this snapshot was built as latest, not whether it is still
    /// latest. Missing checkpoint hints and CRCs at this snapshot's version remain absent.
    /// Rebuild it with [`SnapshotBuilder::with_snapshot_hint`] for the same table root.
    ///
    /// Original commit and compaction paths are retained together.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn to_snapshot_hint(&self) -> KernelResult<SnapshotHint> {
        SnapshotHint::from_snapshot(self)
    }

    /// Log segment this snapshot uses
    #[internal_api]
    pub(crate) fn log_segment(&self) -> &LogSegment {
        &self.log_segment
    }

    /// Whether the last applicable incremental build requested ignoring new checkpoints.
    ///
    /// This records the build policy, not whether its listing actually found a checkpoint.
    pub(crate) fn skipped_new_checkpoints(&self) -> bool {
        self.skipped_new_checkpoints
    }

    /// The CRC iff it sits exactly at this snapshot's version. When `Some`, queries backed by the
    /// CRC hit cache at zero I/O. Returns `None` when no CRC was resolved or the resolved CRC is
    /// stale.
    #[internal_api]
    pub(crate) fn crc_at_version(&self) -> Option<&Arc<Crc>> {
        self.crc.at_version()
    }

    /// The held CRC regardless of version, for reuse that does not require an at-version CRC
    /// (e.g. checksum writes). Prefer [`Self::crc_at_version`] for authoritative queries.
    /// Replaying `allFiles` from this CRC requires applying commits newer than its version.
    pub(crate) fn base_crc(&self) -> Option<&Arc<Crc>> {
        self.crc.base()
    }

    /// The stale CRC a tail-only replay can start from: [`Self::base_crc`], unless an AMT
    /// `checkpoint` action is newer. That action stands in for the commits at or below its
    /// version, which may no longer be listed, so replay must read it instead.
    fn tail_replay_base_crc(&self, engine: &dyn Engine) -> KernelResult<Option<&Arc<Crc>>> {
        let Some(base) = self.base_crc() else {
            return Ok(None);
        };
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(checkpoint) = self.latest_checkpoint_action(engine)?
            && !Version::try_from(checkpoint.version()).is_ok_and(|v| v <= base.version)
        {
            return Ok(None);
        }
        #[cfg(not(feature = "adaptive-metadata-in-dev"))]
        let _ = engine;
        Ok(Some(base))
    }

    pub fn table_root(&self) -> &Url {
        self.table_configuration.table_root()
    }

    /// Version of this `Snapshot` in the table.
    pub fn version(&self) -> Version {
        self.table_configuration().version()
    }

    /// Whether this snapshot was at the latest table version when it was built.
    ///
    /// This is best-effort: `true` for an ordinary latest-version build, the catalog's ratified
    /// latest version, a post-commit snapshot, or a snapshot hint marked `Latest` by its connector.
    /// Kernel does not independently verify hint freshness. This is not a liveness guarantee:
    /// another writer may commit a newer version afterward, so a `true` snapshot can already be
    /// stale. Rebuilding this version from this snapshot or its hint with a newer catalog bound
    /// clears the returned snapshot's flag. This snapshot remains unchanged.
    ///
    /// Version-preserving derivations ([`Self::checkpoint`], [`Self::write_checksum`],
    /// [`Self::publish`]) do not change this flag: they carry it over from the source snapshot.
    pub fn is_built_as_latest(&self) -> bool {
        self.built_as_latest
    }

    /// Table [`Schema`] at this `Snapshot`s version.
    ///
    /// [`Schema`]: crate::schema::Schema
    pub fn schema(&self) -> SchemaRef {
        self.table_configuration.logical_schema()
    }

    /// Estimated owned heap size in bytes for this snapshot. Best-effort estimate
    /// for capacity tracking, not authoritative.
    ///
    /// Counts only the dominant per-snapshot heap contributors, normally > 70% of the snapshot's
    /// owned heap size:
    /// - For every listed log path (commit, compaction, checkpoint, latest CRC, latest commit): the
    ///   filename / extension / Url string heap.
    /// - Vec buffer capacity (`capacity * size_of::<ParsedLogPath>()`) for the three Vec fields on
    ///   `LogSegmentFiles`.
    /// - Cached checkpoint sidecar descriptors and their Url strings, after resolution.
    /// - The log root Url string.
    /// - The raw `schemaString` JSON on table metadata.
    ///
    /// The raw `schemaString` JSON is counted for each snapshot even when shared, so summing
    /// estimates across snapshots may count the same buffer more than once. Other Arc-shared
    /// variables (e.g. logical/physical schemas, `crc`) are not counted, as they are not owned by
    /// a single snapshot.
    ///
    /// Other variables' contributions to heap size are relatively small, so they are not counted
    /// here.
    ///
    /// Runs in O(n) over listed log files and cached sidecars.
    ///
    /// TODO(#2757): Optimize the estimation accuracy.
    pub fn estimated_owned_heap_size_bytes(&self) -> usize {
        let size = self.log_segment.listed.estimated_heap_size_bytes()
            + self.log_segment.log_root.as_str().len()
            + self
                .table_configuration()
                .metadata()
                .schema_string()
                .capacity();
        #[cfg(feature = "declarative-plans")]
        let size = size
            + self
                .checkpoint_info
                .get()
                .and_then(Option::as_ref)
                .map(|info| info.sidecars.as_ref())
                .map_or(0, |sidecars| {
                    std::mem::size_of_val(sidecars)
                        + sidecars
                            .iter()
                            .map(|file| file.location.as_str().len())
                            .sum::<usize>()
                });
        size
    }

    /// Returns the table properties at this snapshot's version.
    ///
    /// Typed access parses and caches requested values and errors; defaults apply only when a
    /// value is absent. Unknown keys retain their original values.
    pub fn table_properties(&self) -> &TableProperties {
        self.table_configuration().table_properties()
    }

    /// The table's CHECK constraints at this snapshot's version, sorted by name and then SQL.
    /// Empty when the table declares none.
    ///
    /// A connector writing to the table discovers them from
    /// [`Transaction::check_constraints`](crate::transaction::Transaction::check_constraints)
    /// instead.
    #[cfg(feature = "check-constraints-in-dev")]
    pub fn check_constraints(&self) -> &[CheckConstraint] {
        self.table_configuration().check_constraints()
    }

    /// The table's [`GeneratedColumn`]s at this snapshot's version, in schema order. Empty when
    /// the table has none, or when its protocol doesn't support the `generatedColumns` writer
    /// feature.
    ///
    /// A connector writing to the table discovers them from
    /// [`Transaction::generated_columns`](crate::transaction::Transaction::generated_columns)
    /// instead.
    ///
    /// # Errors
    ///
    /// Returns a schema error if a generated column's `delta.generationExpression` metadata is not
    /// a string.
    pub fn generated_columns(&self) -> KernelResult<Vec<GeneratedColumn>> {
        self.table_configuration().generated_columns()
    }

    /// The state of this snapshot's table as of the snapshot's version, which
    /// [`CommitRange::commit_summaries`](crate::commit_range::CommitRange::commit_summaries)
    /// takes as the state before a range.
    #[cfg(feature = "declarative-cdf-in-dev")]
    pub fn table_state(&self) -> TableState {
        TableState::new(self.version(), Arc::new(self.table_configuration().clone()))
    }

    /// Returns the protocol-derived table properties as a map of key-value pairs.
    ///
    /// This includes:
    /// - `delta.minReaderVersion` and `delta.minWriterVersion`
    /// - `delta.feature.<name> = "supported"` for each reader and writer feature (when using table
    ///   features protocol, i.e. reader version 3 / writer version 7)
    #[allow(unused)]
    #[internal_api]
    pub(crate) fn get_protocol_derived_properties(&self) -> HashMap<String, String> {
        let protocol = self.table_configuration().protocol();

        let mut properties = HashMap::from([
            (
                MIN_READER_VERSION.into(),
                protocol.min_reader_version().to_string(),
            ),
            (
                MIN_WRITER_VERSION.into(),
                protocol.min_writer_version().to_string(),
            ),
        ]);

        let features = protocol
            .reader_features()
            .into_iter()
            .flatten()
            .chain(protocol.writer_features().into_iter().flatten());

        for feature in features {
            properties
                .entry(format!("delta.feature.{}", feature.as_ref()))
                .or_insert_with(|| "supported".to_string());
        }

        properties
    }

    /// Get the raw metadata configuration for this table.
    ///
    /// This returns the `Metadata.configuration` map as stored in the Delta log, containing
    /// user-defined properties, delta table properties (e.g., `delta.enableInCommitTimestamps`),
    /// and application-specific properties (e.g., `io.unitycatalog.tableId`).
    #[allow(unused)]
    #[internal_api]
    pub(crate) fn metadata_configuration(&self) -> &TableProperties {
        self.table_configuration().metadata().configuration()
    }

    /// Get the [`TableConfiguration`] for this [`Snapshot`].
    #[internal_api]
    pub(crate) fn table_configuration(&self) -> &TableConfiguration {
        &self.table_configuration
    }

    /// Fetch the latest version of the provided `application_id` for this snapshot. Filters the
    /// txn based on the delta.setTransactionRetentionDuration property and lastUpdated.
    ///
    /// Serves from an at-version CRC when it has the app_id (or authoritatively lacks it); else
    /// roots a tail-only scan in a stale but `Complete` CRC, skipping the checkpoint; else full log
    /// replay.
    ///
    /// Reports metrics: `SetTransactionLoadSuccess` or `SetTransactionLoadFailure`.
    #[instrument(
        parent = &self.span,
        name = SET_TRANSACTION_LOADED_SPAN,
        skip_all,
        err,
        fields(report, operation_id = %MetricId::new(), from_cache, found)
    )]
    fn get_app_id_version(&self, application_id: &str, engine: &dyn Engine) -> Result<Option<i64>> {
        fn record_metric(from_cache: bool, found: bool) {
            let span = tracing::Span::current();
            span.record("from_cache", from_cache);
            span.record("found", found);
        }

        let expiration_timestamp =
            calculate_transaction_expiration_timestamp(self.table_properties())?;

        // Fast path: serve from CRC if available at this version.
        if let Some(crc) = self.crc_at_version() {
            match &crc.set_transaction_state {
                SetTransactionState::Complete(map) => {
                    // Complete is authoritative: a miss means the app_id has no transaction.
                    let version = map
                        .get(application_id)
                        .and_then(|txn| txn.non_expired_version(expiration_timestamp));
                    record_metric(true, version.is_some());
                    return Ok(version);
                }
                SetTransactionState::Partial(map) => {
                    // Hit is authoritative; miss falls through to log replay below.
                    if let Some(txn) = map.get(application_id) {
                        let version = txn.non_expired_version(expiration_timestamp);
                        record_metric(true, version.is_some());
                        return Ok(version);
                    }
                }
            }
        }

        // A stale but authoritative (`Complete`) CRC roots a tail-only scan over the commits after
        // it, skipping the checkpoint. A stale `Partial` CRC (one whose file lacked the
        // `setTransactions` field) has no authoritative transaction set, so it cannot root the
        // scan and falls through to the full replay below.
        if let Some(base) = self.tail_replay_base_crc(engine)?
            && self
                .log_segment()
                .has_original_commits(Some(base.version), self.version())
            && let SetTransactionState::Complete(base_active) = &base.set_transaction_state
        {
            debug!(
                base_crc_version = base.version,
                "Resolving application transaction from CRC and tail commits"
            );
            let txn = SetTransactionScanner::get_one_rooted_in_crc(
                self.log_segment(),
                application_id,
                base_active,
                base.version,
                engine,
            )?;
            let version = txn.and_then(|txn| txn.non_expired_version(expiration_timestamp));
            // TODO: report a distinct metric source here. A rooted tail scan is neither a
            //       cache hit nor a full replay, yet `from_cache = false` buckets it with
            //       full replay, hiding the checkpoint-skipping win. A 3-variant source enum
            //       (cache / crc-rooted / full-replay) would let metrics measure it.
            record_metric(false, version.is_some());
            return Ok(version);
        }

        // Fallback: full log replay. Scan for the newest txn and apply expiration to it, like the
        // CRC paths above.
        debug!("Resolving application transaction by full log replay: no authoritative CRC answer");
        let txn = SetTransactionScanner::get_one(self, application_id, engine)?;
        let version = txn.and_then(|txn| txn.non_expired_version(expiration_timestamp));
        record_metric(false, version.is_some());
        Ok(version)
    }

    /// Fetch the latest transaction version for every application id in this snapshot.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) fn get_app_id_versions(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<SetTransactionMap> {
        if let Some(crc) = self.crc_at_version()
            && let SetTransactionState::Complete(map) = &crc.set_transaction_state
        {
            return Ok(map.clone());
        }
        SetTransactionScanner::get_all(self, engine)
    }

    /// Fetch the domainMetadata for a specific domain in this snapshot. This returns the latest
    /// configuration for the domain, or None if the domain does not exist.
    ///
    /// Note that this method performs log replay (fetches and processes metadata from storage).
    fn get_domain_metadata(
        &self,
        domain: &str,
        engine: &dyn Engine,
        correlation_id: Option<&str>,
    ) -> KernelResult<Option<String>> {
        if domain.starts_with(INTERNAL_DOMAIN_PREFIX) {
            return Err(KernelError::generic(
                "User DomainMetadata are not allowed to use system-controlled 'delta.*' domain",
            ));
        }

        self.get_domain_metadata_internal(domain, engine, correlation_id)
    }

    /// Get the row-tracking high-water mark for this snapshot.
    ///
    /// Returns `None` when the snapshot has no active `delta.rowTracking` domain metadata.
    /// `Some(`[`crate::ROW_TRACKING_INITIAL_HIGH_WATER_MARK`]`)` means row tracking is active but
    /// no row IDs have been assigned yet.
    ///
    /// Reads domain metadata, potentially replaying the log, and returns an error if the metadata
    /// cannot be read or its JSON configuration is malformed.
    fn get_row_tracking_high_water_mark(
        &self,
        engine: &dyn Engine,
        correlation_id: Option<&str>,
    ) -> KernelResult<Option<i64>> {
        self.get_domain_metadata_internal(ROW_TRACKING_DOMAIN_NAME, engine, correlation_id)?
            .map(|config| parse_row_tracking_high_water_mark(&config))
            .transpose()
    }

    /// Get per-clustering-column descriptors for this snapshot, if clustering is enabled.
    ///
    /// Returns `Ok(Some(infos))` when the ClusteredTable feature is enabled and the
    /// `delta.clustering` domain has a current entry (`infos` may be empty if the entry lists
    /// none), `Ok(None)` when the feature is absent or the domain has no current entry, or an
    /// error if the clustering metadata is malformed. Descriptors are returned in the order the
    /// columns appear in the domain.
    ///
    /// Each `ClusteringColumnInfo` carries the physical reference (as stored in the domain), the
    /// logical reference resolved against the table schema, and the column's data type.
    ///
    /// Note that this method performs log replay (fetches and processes metadata from storage).
    ///
    /// # Errors
    ///
    /// Returns an error if the clustering domain metadata is malformed, or if a physical
    /// column name cannot be resolved to a logical name in the schema.
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    fn get_clustering_column_infos(
        &self,
        engine: &dyn Engine,
        correlation_id: Option<&str>,
    ) -> KernelResult<Option<Vec<ClusteringColumnInfo>>> {
        let Some(physical_columns) =
            self.get_physical_clustering_columns(engine, correlation_id)?
        else {
            return Ok(None);
        };
        let column_mapping_mode = self.table_configuration.column_mapping_mode();
        let logical_schema = self.table_configuration.logical_schema();
        let infos = physical_columns
            .into_iter()
            .map(|physical_col| {
                let (logical_col, data_type) = physical_to_logical_column_name_and_type(
                    &logical_schema,
                    &physical_col,
                    column_mapping_mode,
                )?;
                Ok(ClusteringColumnInfo {
                    physical_column: physical_col,
                    logical_column: logical_col,
                    data_type,
                })
            })
            .collect::<KernelResult<Vec<_>>>()?;
        Ok(Some(infos))
    }

    /// Get the clustering columns for this snapshot, if the table has clustering enabled.
    ///
    /// Returns `Ok(Some(columns))` when the ClusteredTable feature is enabled and the
    /// `delta.clustering` domain has a current entry (`columns` may be empty if the entry lists
    /// none), `Ok(None)` when the feature is absent or the domain has no current entry, or an
    /// error if the clustering metadata is malformed.
    ///
    /// The columns are returned as physical column names, respecting the column mapping mode.
    /// Note that this method performs log replay (fetches and processes metadata from storage).
    fn get_physical_clustering_columns(
        &self,
        engine: &dyn Engine,
        correlation_id: Option<&str>,
    ) -> KernelResult<Option<Vec<ColumnName>>> {
        match self.get_clustering_domain_metadata(engine, correlation_id)? {
            Some(config) => Ok(Some(parse_clustering_columns(&config)?)),
            None => Ok(None),
        }
    }

    /// Read the raw JSON configuration of the `delta.clustering` domain.
    ///
    /// Returns `Ok(None)` when the `ClusteredTable` feature is absent on the protocol, or when
    /// the domain has no current entry. The JSON has the shape
    /// `{"clusteringColumns":[["col1"],["addr","city"], ...]}` with physical column names.
    fn get_clustering_domain_metadata(
        &self,
        engine: &dyn Engine,
        correlation_id: Option<&str>,
    ) -> KernelResult<Option<String>> {
        if !self
            .table_configuration
            .protocol()
            .has_table_feature(&TableFeature::ClusteredTable)
        {
            return Ok(None);
        }
        self.get_domain_metadata_internal(CLUSTERING_DOMAIN_NAME, engine, correlation_id)
    }

    /// Load domain metadata: if Complete in the CRC, answer from the cache; else if every
    /// requested domain is in a Partial cache, also answer from the cache; else if a stale Complete
    /// CRC no older than an AMT checkpoint action is held, scan only the commits after it and
    /// reconcile against its map; else full log replay. `domains == None` means load all.
    ///
    /// Reports metrics: `DomainMetadataLoadSuccess` or `DomainMetadataLoadFailure`.
    #[instrument(
        parent = &self.span,
        name = DOMAIN_METADATA_LOADED_SPAN,
        skip_all,
        err,
        fields(report, operation_id = %MetricId::new(), correlation_id = correlation_id.unwrap_or(""), from_cache, num_domains_returned)
    )]
    fn get_domain_metadatas_internal(
        &self,
        engine: &dyn Engine,
        domains: Option<&HashSet<&str>>,
        correlation_id: Option<&str>,
    ) -> KernelResult<DomainMetadataMap> {
        fn record_metric(from_cache: bool, num_domains_returned: usize) {
            let span = tracing::Span::current();
            span.record("from_cache", from_cache);
            span.record("num_domains_returned", num_domains_returned as u64);
        }

        // Fast path: serve from CRC if it tracks domain metadata at this version.
        if let Some(crc) = self.crc_at_version() {
            match &crc.domain_metadata_state {
                DomainMetadataState::Complete(map) => {
                    let hits: DomainMetadataMap = match domains {
                        None => map.clone(),
                        // Look up each filter key. A miss means the domain does not exist
                        // at this version (Complete is authoritative for misses), so skip
                        // it and return whatever hits we found.
                        Some(filter) => filter
                            .iter()
                            .filter_map(|&k| map.get(k).map(|v| (k.to_string(), v.clone())))
                            .collect(),
                    };
                    record_metric(true, hits.len());
                    return Ok(hits);
                }
                DomainMetadataState::Partial(map) => {
                    if let Some(filter) = domains {
                        // Look up each filter key. A miss means we do not know whether the
                        // domain exists, so abandon the cache and fall through to log
                        // replay. `collect::<Option<_>>` short-circuits on the first None.
                        // TODO(#2572): track tombstoned domains in `Partial` so removals
                        //              observed during apply can return authoritative
                        //              `None` instead of falling through.
                        let hits: Option<DomainMetadataMap> = filter
                            .iter()
                            .map(|&k| map.get(k).map(|v| (k.to_string(), v.clone())))
                            .collect();
                        if let Some(hits) = hits {
                            record_metric(true, hits.len());
                            return Ok(hits);
                        }
                    }
                }
            }
        }
        // A stale but authoritative (`Complete`) CRC roots a tail-only scan over the commits after
        // it, skipping the checkpoint. A stale `Partial` CRC (one whose file lacked the
        // `domainMetadata` field) has no authoritative active-domain set, so it cannot root the
        // scan and falls through to the full replay below.
        if let Some(base) = self.tail_replay_base_crc(engine)?
            && self
                .log_segment()
                .has_original_commits(Some(base.version), self.version())
            && let DomainMetadataState::Complete(base_active) = &base.domain_metadata_state
        {
            debug!(
                base_crc_version = base.version,
                "Resolving domain metadata from CRC and tail commits"
            );
            let rooted = self.log_segment().scan_domain_metadatas_rooted_in_crc(
                base.version,
                base_active,
                domains,
                engine,
            )?;
            // TODO: report a distinct metric source here. A rooted tail scan is neither a
            //       cache hit nor a full replay, yet `from_cache = false` buckets it with
            //       full replay, hiding the checkpoint-skipping win. A 3-variant source enum
            //       (cache / crc-rooted / full-replay) would let metrics measure it.
            record_metric(false, rooted.len());
            return Ok(rooted);
        }

        // Fallback: scan the log_segment from scratch.
        // TODO: a Partial cache already covers the commits read during snapshot load. A
        //       miss search could skip that range and only scan the older commits, then
        //       union those results with the Partial cache's entries to produce the final
        //       answer.
        debug!("Resolving domain metadata by full log replay: no authoritative CRC answer");
        let replayed = scan_domain_metadata_actions(
            self.read_log_actions(engine, LOG_DOMAIN_METADATA_SCHEMA.clone())?,
            domains,
        )?;
        record_metric(false, replayed.len());
        Ok(replayed)
    }

    /// Fetch both user-controlled and system-controlled domain metadata for a specific domain
    /// in this snapshot.
    ///
    /// Returns the latest configuration for the domain, or `None` if the domain does not exist
    /// (or was removed). Unlike [`Snapshot::get_domain_metadata`], this does not reject `delta.*`
    /// domains.
    #[allow(unused)]
    fn get_domain_metadata_internal(
        &self,
        domain: &str,
        engine: &dyn Engine,
        correlation_id: Option<&str>,
    ) -> KernelResult<Option<String>> {
        let mut map = self.get_domain_metadatas_internal(
            engine,
            Some(&HashSet::from([domain])),
            correlation_id,
        )?;
        Ok(map.remove(domain).map(|dm| dm.configuration().to_owned()))
    }

    /// Fetch all non-internal domain metadata for this snapshot as a `Vec`.
    ///
    /// Internal (`delta.*`) domains are filtered out.
    #[allow(unused)]
    fn get_all_domain_metadata(
        &self,
        engine: &dyn Engine,
        correlation_id: Option<&str>,
    ) -> KernelResult<Vec<DomainMetadata>> {
        let all_metadata = self.get_domain_metadatas_internal(engine, None, correlation_id)?;
        Ok(all_metadata
            .into_values()
            .filter(|domain| !domain.is_internal())
            .collect())
    }

    /// Returns file-level statistics, or `None` if this snapshot has no CRC at its version (none
    /// resolved, or the resolved CRC is stale), or its CRC does not have `Complete` file stats.
    /// Also returns `None` for adaptive metadata and Iceberg-native V4 tables, whose CRC can miss
    /// file changes. Performs no I/O.
    pub fn get_file_stats_if_present(&self) -> Option<FileStats> {
        self.crc_at_version()
            .and_then(|crc| crc.file_stats().cloned())
    }

    /// Get the In-Commit Timestamp (ICT) for this snapshot.
    ///
    /// Returns the `inCommitTimestamp` from the CommitInfo action of the commit that created this
    /// snapshot.
    ///
    /// # Returns
    /// - `Ok(Some(timestamp))` - ICT is enabled and available for this version
    /// - `Ok(None)` - ICT is not enabled
    /// - `Err(...)` - ICT is enabled but cannot be read, or enablement version is invalid
    #[instrument(parent = &self.span, name = "snap.get_ict", skip_all, err)]
    fn get_in_commit_timestamp(&self, engine: &dyn Engine) -> Result<Option<i64>> {
        // Get ICT enablement info and check if we should read ICT for this version
        let enablement = self
            .table_configuration()
            .in_commit_timestamp_enablement()?;

        // Return None if ICT is not enabled at all
        if matches!(enablement, InCommitTimestampEnablement::NotEnabled) {
            return Ok(None);
        }

        // If ICT is enabled with an enablement version, verify the enablement version is not in the
        // future
        if let InCommitTimestampEnablement::Enabled {
            enablement: Some((enablement_version, _)),
        } = enablement
            && self.version() < enablement_version
        {
            return Err(KernelError::generic(format!(
                "Invalid state: snapshot at version {} has ICT enablement version {} in the future",
                self.version(),
                enablement_version
            ))
            .into());
        }

        // Fast path: serve ICT from CRC if available at this version.
        if let Some(crc) = self.crc_at_version() {
            match crc.in_commit_timestamp_opt {
                Some(ict) => return Ok(Some(ict)),
                None => {
                    return Err(KernelError::generic(format!(
                        "In-Commit Timestamp not found in CRC file at version {}",
                        self.version()
                    ))
                    .into());
                }
            }
        }

        // Fallback: read the ICT from the latest original commit.
        self.latest_commit_file()?
            .read_in_commit_timestamp(engine)
            .map(Some)
            .map_err(Into::into)
    }

    /// The `lastManifestCommit` (adaptiveMetadata) as of this snapshot's version: the latest
    /// manifest commit at or before it.
    ///
    /// Returns `Ok(None)` when the `adaptiveMetadata-preview` feature is not enabled or no
    /// manifest commit exists yet.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::MissingVersion`] when this version's commit file must be read but is
    /// not in the log segment, or an error if the file cannot be read.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[instrument(parent = &self.span, name = "snap.last_manifest_commit", skip_all, err)]
    pub(crate) fn last_manifest_commit(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Option<LastManifestCommit>> {
        if !self.has_adaptive_metadata() {
            return Ok(None);
        }
        if let Some(resolved) = self.last_manifest_commit.get() {
            return Ok(resolved.clone());
        }
        Ok(self.read_ict_and_last_manifest_commit(engine)?.1)
    }

    /// Whether the snapshot's table has adaptive metadata enabled.
    pub(crate) fn has_adaptive_metadata(&self) -> bool {
        self.table_configuration()
            .is_feature_supported(&TableFeature::AdaptiveMetadataPreview)
    }

    /// Reads the In-Commit Timestamp and `lastManifestCommit` from this version's commit file,
    /// caching the `lastManifestCommit`.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn read_ict_and_last_manifest_commit(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<(i64, Option<LastManifestCommit>)> {
        let (in_commit_timestamp, last_manifest_commit) =
            match &self.log_segment.listed.latest_commit_file {
                Some(commit_file_meta) => {
                    commit_file_meta.read_ict_and_last_manifest_commit(engine)?
                }
                None => return Err(KernelError::MissingVersion(self.version())),
            };
        // A concurrent caller may win the race to fill the cell; both read the same file.
        let _ = self.last_manifest_commit.set(last_manifest_commit.clone());
        Ok((in_commit_timestamp, last_manifest_commit))
    }

    /// Get the timestamp for this snapshot's version, in milliseconds since the Unix epoch.
    ///
    /// When In-Commit Timestamp (ICT) are enabled, returns the In-Commit Timestamp value.
    /// Otherwise, falls back to the filesystem last-modified time of the latest commit file.
    ///
    /// Returns an error if the commit file is missing, the ICT configuration is invalid, or the
    /// ICT value cannot be read.
    ///
    /// See also [`get_in_commit_timestamp`] for ICT-only semantics.
    ///
    /// [`get_in_commit_timestamp`]: Self::get_in_commit_timestamp
    #[instrument(parent = &self.span, name = "snap.get_ts", skip_all, err)]
    fn get_timestamp(&self, engine: &dyn Engine) -> Result<i64> {
        match self
            .table_configuration()
            .in_commit_timestamp_enablement()?
        {
            InCommitTimestampEnablement::NotEnabled => {
                Ok(self.latest_commit_file()?.location.last_modified)
            }
            InCommitTimestampEnablement::Enabled { .. } => {
                self.get_in_commit_timestamp(engine)?.ok_or_else(|| {
                    KernelError::internal_error(format!(
                        "Invalid state: version {}, ICT is enabled \
                        but get_in_commit_timestamp returned None",
                        self.version()
                    ))
                    .into()
                })
            }
        }
    }

    fn latest_commit_file(&self) -> KernelResult<&ParsedLogPath> {
        self.log_segment
            .listed
            .latest_commit_file
            .as_ref()
            .ok_or_else(|| {
                if !self.log_segment.has_complete_original_commits() {
                    KernelError::OriginalCommitsUnavailable {
                        start_version: self.version(),
                        end_version: self.version(),
                    }
                } else {
                    KernelError::MissingVersion(self.version())
                }
            })
    }

    // ============================================================================
    // Downstream operation builders
    // ============================================================================

    /// Create a [`ScanBuilder`] for an `SnapshotRef`.
    pub fn scan_builder(self: Arc<Self>) -> ScanBuilder {
        ScanBuilder::new(self)
    }

    /// Create an [`IncrementalScanBuilder`] for the range `(base_version, self.version()]`.
    ///
    /// Use this to advance a cached file listing from `base_version` to this snapshot's
    /// version without doing a full scan. See [`IncrementalScanBuilder`] for details.
    pub fn incremental_scan_builder(
        self: Arc<Self>,
        base_version: Version,
    ) -> IncrementalScanBuilder {
        IncrementalScanBuilder::new(self, base_version)
    }

    /// Creates a builder with the given `operation`, connector `engine_info`, and `data_change`.
    ///
    /// Returns a builder supporting both data-changing transactions and schema changes.
    /// Operation and engine info are recorded in `commitInfo`. All three inputs are immutable.
    /// Set `data_change` to `true` when inserting or deleting rows or updating their values, even
    /// if the row count stays the same. Use `false` for metadata-only changes, such as adding a
    /// nullable column with `ALTER TABLE`, or compaction that rewrites files without changing any
    /// records. Kernel preserves this value even when no files are staged; it does not compare
    /// file contents to verify it. Invalid names and incompatible intent are rejected by
    /// [`UpdateTableTransactionBuilder::build`].
    ///
    /// Operation, engine info, and data-change intent are required:
    ///
    /// ```compile_fail,E0061
    /// # use delta_kernel::snapshot::SnapshotRef;
    /// # use delta_kernel::transaction::UpdateTableOperation;
    /// fn configure(snapshot: SnapshotRef) {
    ///     let _ = snapshot.clone().update_table();
    ///     let _ = snapshot.update_table(UpdateTableOperation::Write);
    /// }
    /// ```
    ///
    /// ```compile_fail,E0061
    /// # use delta_kernel::snapshot::SnapshotRef;
    /// # use delta_kernel::transaction::UpdateTableOperation;
    /// fn configure(snapshot: SnapshotRef) {
    ///     let _ = snapshot.update_table(UpdateTableOperation::Write, "my-app/1.0");
    /// }
    /// ```
    ///
    /// Intent cannot be replaced with a setter:
    ///
    /// ```compile_fail,E0599
    /// # use delta_kernel::transaction::Transaction;
    /// fn configure(transaction: Transaction) {
    ///     let _ = transaction.with_engine_info("my-app/1.0");
    /// }
    /// ```
    ///
    /// ```compile_fail,E0599
    /// # use delta_kernel::transaction::UpdateTableTransactionBuilder;
    /// fn configure(builder: UpdateTableTransactionBuilder) {
    ///     let _ = builder.with_engine_info("my-app/1.0");
    /// }
    /// ```
    ///
    /// ```compile_fail,E0599
    /// # use delta_kernel::transaction::UpdateTableTransactionBuilder;
    /// fn configure(builder: UpdateTableTransactionBuilder) {
    ///     let _ = builder.with_data_change(true);
    /// }
    /// ```
    ///
    /// ```compile_fail,E0599
    /// # use delta_kernel::transaction::Transaction;
    /// fn configure(transaction: Transaction) {
    ///     let _ = transaction.with_data_change(true);
    /// }
    /// ```
    pub fn update_table(
        self: Arc<Self>,
        operation: UpdateTableOperation,
        engine_info: impl Into<String>,
        data_change: bool,
    ) -> UpdateTableTransactionBuilder {
        UpdateTableTransactionBuilder::new(self, operation, engine_info.into(), data_change)
    }

    /// Creates a [`CheckpointWriter`] for generating a checkpoint from this snapshot.
    ///
    /// See the [`crate::checkpoint`] module documentation for more details on checkpoint types
    /// and the overall checkpoint process.
    ///
    /// # Errors
    ///
    /// Returns an error if Kernel does not support reading or writing the table, if Kernel does
    /// not support standalone checkpoints for the table (adaptiveMetadata), or if the snapshot is
    /// not published.
    pub fn create_checkpoint_writer(
        self: Arc<Self>,
        engine: &dyn Engine,
    ) -> Result<CheckpointWriter> {
        CheckpointWriter::try_new(self, engine)
    }

    /// Creates a [`LogCompactionWriter`] for generating a log compaction file.
    ///
    /// Log compaction aggregates commit files in a version range into a single compacted file,
    /// improving performance by reducing the number of files to process during log replay.
    ///
    /// # Parameters
    /// - `start_version`: The first version to include in the compaction (inclusive)
    /// - `end_version`: The last version to include in the compaction (inclusive)
    ///
    /// # Returns
    /// A [`LogCompactionWriter`] that can be used to generate the compaction file.
    ///
    /// NOTE: This method is currently a no-op because log compaction is disabled (#2337)
    pub fn log_compaction_writer(
        self: Arc<Self>,
        start_version: Version,
        end_version: Version,
    ) -> KernelResult<LogCompactionWriter> {
        self.table_configuration().ensure_no_load_only_features()?;
        LogCompactionWriter::try_new(self, start_version, end_version)
    }

    /// Atomically writes a minor log compaction and returns its file metadata.
    ///
    /// Requires a plan executor and a fresh latest snapshot built with checkpoint discovery.
    /// Compacts published commits with `start_version < end_version <= self.version()`,
    /// after the snapshot's checkpoint. Staged commit paths are unsupported.
    /// Reuses compactions fully contained in the interval. Retains winning removes, transactions,
    /// and domain deletions from its inputs regardless of age; includes protocol and metadata only
    /// when present.
    /// File actions have `dataChange=true`.
    ///
    /// Errors on existing destinations. Gaps in listed commits return
    /// `DELTA_VERSIONS_NOT_CONTIGUOUS`; missing selected input files return
    /// `DELTA_TRUNCATED_TRANSACTION_LOG`. AMT and automatic compaction are unsupported.
    #[cfg(feature = "declarative-plans")]
    pub fn compact_log(
        &self,
        engine: &dyn Engine,
        start_version: Version,
        end_version: Version,
    ) -> Result<FileMeta> {
        let executor = engine.require_plan_executor()?;
        self.table_configuration().ensure_read_write_supported()?;
        if self
            .table_configuration()
            .is_feature_supported(&TableFeature::AdaptiveMetadataPreview)
        {
            return Err(KernelError::unsupported(
                "Declarative log compaction does not support adaptiveMetadata",
            )
            .into());
        }
        let segment = self.log_compaction_segment(start_version, end_version)?;
        let actions = MetadataPlanner::new(&segment, ActionSet::ALL, true)
            .with_stats(StatsOptions::json_only())
            .replay()?
            .project_patch(|patch| {
                // Replay ignores dataChange in compacted state; use true for both file actions.
                patch
                    .replace_expr_at([ADD_NAME], "dataChange", lit(true))
                    .replace_expr_at([REMOVE_NAME], "dataChange", lit(true))
                    .drop(VERSION)
            })?;
        let path =
            ParsedLogPath::new_log_compaction(self.table_root(), start_version, end_version)?;
        let plan = PlanBuilder::write_json([actions], WriteJson::new(path.location))?
            .project_file_meta()?
            .build()?;
        match executor.execute_plan_into::<FileMeta>(plan) {
            Ok(file_meta) => Ok(file_meta),
            Err(error) => match error.without_backtrace() {
                KernelError::FileNotFound(path) => {
                    let config = self.table_configuration().metadata().configuration();
                    Err(Error::Delta(DeltaError::truncated_transaction_log(
                        path.clone(),
                        end_version,
                        config.get_raw(LOG_RETENTION_DURATION),
                        config.get_raw(CHECKPOINT_RETENTION_DURATION),
                        Some(Box::new(error)),
                    )))
                }
                _ => Err(Error::Kernel(error)),
            },
        }
    }

    // ============================================================================
    // Mutations
    // ============================================================================

    /// Writes a version checksum (CRC) file for this snapshot. Writers should call this after
    /// every commit because checksums enable faster snapshot loading and table state validation.
    ///
    /// The CRC is resolved best-effort from the newest available root: an in-memory CRC at this
    /// version, a stale on-disk CRC advanced to this version, a checkpoint advanced to this
    /// version, or the full commit history.
    ///
    /// Returns a tuple of [`ChecksumWriteResult`] and a [`SnapshotRef`]. On
    /// [`ChecksumWriteResult::Written`], the returned snapshot has the CRC file recorded in
    /// its log segment. On [`ChecksumWriteResult::AlreadyExists`], the original snapshot is
    /// returned unchanged.
    ///
    /// Reports one [`crate::metrics::MetricEvent::ChecksumWriteSuccess`] or
    /// [`crate::metrics::MetricEvent::ChecksumWriteFailure`] event when the call returns.
    ///
    /// # Errors
    ///
    /// - If Kernel does not support reading or writing the table.
    /// - [`KernelError::ChecksumWriteUnsupported`] if no CRC can be resolved for this version, if
    ///   the resolved CRC's `file_stats_state` is `Indeterminate` (a non-incremental operation like
    ///   Manual Update, or a counted file action with a missing size; recoverable with a full state
    ///   reconstruction in the future), or if `delta.enableInCommitTimestamps` is `true` but
    ///   `inCommitTimestampOpt` is absent.
    /// - The underlying read error if in-commit timestamps are enabled but the timestamp cannot be
    ///   read from the commit file.
    /// - I/O errors from the engine's storage handler if the write fails.
    #[instrument(parent = &self.span, name = CHECKSUM_WRITE_SPAN, skip_all, err,
        fields(report, operation_id = %MetricId::new(), outcome, resolution_mode, bytes_written))]
    pub fn write_checksum(
        self: &SnapshotRef,
        engine: &dyn Engine,
    ) -> Result<(ChecksumWriteResult, SnapshotRef)> {
        let has_crc_on_disk = self
            .log_segment
            .listed
            .latest_crc_file
            .as_ref()
            .is_some_and(|f| f.version == self.version());

        if has_crc_on_disk {
            info!(
                "CRC file already exists on disk at version {}",
                self.version()
            );
            tracing::Span::current()
                .record("outcome", ChecksumWriteOutcome::AlreadyExists.as_ref());
            return Ok((ChecksumWriteResult::AlreadyExists, Arc::clone(self)));
        }

        self.table_configuration().ensure_read_write_supported()?;

        let crc = self.resolve_crc_for_write(engine, &tracing::Span::current())?;

        let crc_path = ParsedLogPath::new_crc(self.table_root(), self.version())?;

        match try_write_crc_file(engine, &crc_path.location, &crc) {
            Ok(bytes_written) => {
                info!("Wrote CRC file at {}", crc_path.location);
                let new_log_segment = self.log_segment.try_new_with_crc_file(crc_path)?;
                let new_snapshot = Arc::new(Snapshot::new_with_crc(
                    new_log_segment,
                    self.table_configuration().clone(),
                    Some(crc),
                    self.built_as_latest,
                    self.skipped_new_checkpoints,
                )?);
                tracing::Span::current().record("bytes_written", bytes_written);
                Ok((ChecksumWriteResult::Written, new_snapshot))
            }
            Err(error) if matches!(&error, Error::Kernel(kernel_error) if matches!(kernel_error.without_backtrace(), KernelError::FileAlreadyExists(_))) =>
            {
                info!(
                    "Another writer beat us to writing CRC file at {}",
                    crc_path.location
                );
                tracing::Span::current()
                    .record("outcome", ChecksumWriteOutcome::AlreadyExists.as_ref());
                Ok((ChecksumWriteResult::AlreadyExists, Arc::clone(self)))
            }
            Err(error) => Err(error),
        }
    }

    /// Resolve the CRC to write for this snapshot's version.
    ///
    /// Tries the newest available root, stopping at the first that applies:
    /// 1. The in-memory CRC, used as-is. E.g. a snapshot at N that did incremental CRC replay from
    ///    a CRC at N-5, or a post-commit snapshot at N+1 built from a CRC at N (on disk or
    ///    computed).
    /// 2. A stale on-disk CRC, advanced over the tail commits via reverse replay.
    /// 3. A checkpoint, advanced over the tail commits via reverse replay.
    /// 4. A full reverse replay of the commit history.
    ///
    /// Returns [`KernelError::ChecksumWriteUnsupported`] when a root is reached but cannot yield a
    /// writable CRC (missing protocol or metadata, or a non-incremental tail that dooms file
    /// stats), or when an adaptiveMetadata log with no checkpoint starts above version 0, so its
    /// file stats live in a content tree.
    ///
    /// The `root` span field records the selected root. `write_span` records its resolution mode.
    #[instrument(parent = &self.span, name = "snap.resolve_crc_for_write", skip_all, err, fields(root))]
    fn resolve_crc_for_write(
        &self,
        engine: &dyn Engine,
        write_span: &tracing::Span,
    ) -> Result<Arc<Crc>> {
        let span = tracing::Span::current();
        let record_root = |root: &str, mode: ChecksumWriteResolutionMode| {
            span.record("root", root);
            write_span.record("resolution_mode", mode.as_ref());
            debug!(
                root,
                resolution_mode = mode.as_ref(),
                "Selected checksum resolution strategy"
            );
        };
        // Case 1: an in-memory CRC at this version is ready to write as-is.
        if let Some(crc) = self.crc_at_version() {
            record_root("in_memory", ChecksumWriteResolutionMode::Cached);
            return Ok(crc.clone());
        }

        let end = self.version();
        let log_segment = &self.log_segment;

        // TODO(#2866): the replays below read only commits, so a CRC over an AMT checkpoint action
        // misses any `txn` or `domainMetadata` entry (inline or in a sidecar) that only the action
        // carries. The CRC must inline those entries or omit the fields.

        // Case 2: a stale base CRC, older than this version. Advance the retained base over the
        // tail commits (a held base is always at or above the checkpoint, so a tail exists).
        if let Some(base) = self.base_crc() {
            record_root("stale_crc", ChecksumWriteResolutionMode::Incremental);
            let crc = log_segment.build_crc_from_base(engine, base)?;
            return Ok(Arc::new(crc));
        }

        // Case 3: no CRC, but a checkpoint to root at.
        if let Some(checkpoint_version) = log_segment.checkpoint_version {
            record_root("checkpoint", ChecksumWriteResolutionMode::Full);
            if checkpoint_version == end {
                // A checkpoint carries no ICT or lastManifestCommit (it has no commitInfo). Since
                // there's no tail delta to carry them either, read them from the commit at the
                // checkpoint version. adaptiveMetadata requires ICT, so one read yields both.
                let mut crc = log_segment
                    .build_crc_from_checkpoint(engine)?
                    .ok_or_else(|| unresolved_crc("checkpoint is missing protocol or metadata"))?;
                #[cfg(feature = "adaptive-metadata-in-dev")]
                if self
                    .table_configuration()
                    .is_feature_supported(&TableFeature::AdaptiveMetadataPreview)
                {
                    let (in_commit_timestamp, last_manifest_commit) =
                        self.read_ict_and_last_manifest_commit(engine)?;
                    crc.in_commit_timestamp_opt = Some(in_commit_timestamp);
                    crc.last_manifest_commit_opt = last_manifest_commit;
                    return Ok(Arc::new(crc));
                }
                crc.in_commit_timestamp_opt = self.get_in_commit_timestamp(engine)?;
                return Ok(Arc::new(crc));
            }
            // Replay the tail commits first: a non-incremental tail dooms file stats no matter
            // what the checkpoint holds, so skip the larger checkpoint read in that case.
            let delta = log_segment.build_crc_delta_from_base(
                engine,
                checkpoint_version,
                Some(FileSizeHistogram::create_default()),
            )?;
            require!(
                delta.is_incremental_safe,
                unresolved_crc(&match &delta.unsupported_operation {
                    Some(operation) => format!("unsupported operation {operation:?}"),
                    None => "commits after the checkpoint are not incremental-safe".to_string(),
                })
            );
            let base = log_segment
                .build_crc_from_checkpoint(engine)?
                .ok_or_else(|| unresolved_crc("checkpoint is missing protocol or metadata"))?;
            // The tail delta carries v_end's ICT, which `apply` sets on the result.
            return Ok(Arc::new(base.apply(delta, end)));
        }

        // An adaptiveMetadata log may be cleaned up below its content root, so a log with no
        // checkpoint that starts above version 0 is rooted at a content tree rather than
        // truncated. Its file stats live in that tree, which kernel does not read yet.
        // TODO(#2866): remove once the base CRC can be built from the AMT checkpoint action and its
        // content tree.
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(first) = log_segment
            .listed
            .ascending_commit_files
            .first()
            .filter(|first| first.version > 0)
            .filter(|_| {
                self.table_configuration()
                    .is_feature_supported(&TableFeature::AdaptiveMetadataPreview)
            })
        {
            span.record("root", "content_tree");
            return Err(unresolved_crc(&format!(
                "Compacted logs are not yet supported with AdaptiveMetadataPreview enabled. The log \
                 starts at version {}.",
                first.version
            )));
        }

        // Case 4: neither CRC nor checkpoint, so reverse-replay the full commit history.
        record_root("version_zero", ChecksumWriteResolutionMode::Full);
        let crc = log_segment
            .build_crc_from_version_zero(engine)?
            .ok_or_else(|| unresolved_crc("commit history is missing protocol or metadata"))?;
        Ok(Arc::new(crc))
    }

    /// Performs a complete checkpoint of this snapshot using the provided engine.
    ///
    /// If a checkpoint already exists at this version, returns
    /// [`CheckpointWriteResult::AlreadyExists`] with the original snapshot unchanged.
    /// Otherwise, writes a checkpoint parquet file and the `_last_checkpoint` file and returns
    /// [`CheckpointWriteResult::Written`] with an updated [`SnapshotRef`] whose log segment
    /// reflects the new checkpoint. Commits and compaction files subsumed by the checkpoint are
    /// dropped from the returned snapshot.
    ///
    /// # Parameters
    /// - `engine`: Engine for data processing and I/O
    /// - `spec`: Checkpoint format specification. `None` uses the default checkpoint settings
    ///   (auto-detecting V1/V2 from table features). For V2 checkpoints, the default is to not
    ///   write sidecar files.
    ///
    /// # Errors
    /// - If Kernel does not support reading or writing the table.
    /// - If the table has adaptiveMetadata enabled: Kernel does not yet support standalone
    ///   checkpoints for such tables.
    /// - If `CheckpointSpec::V2` is used but the table does not support the `v2Checkpoint` feature.
    /// - If `CheckpointSpec::V1` is used but the table supports `v2Checkpoint` feature. Note: the
    ///   Delta protocol permits writing V1 checkpoints to such tables; this is a kernel limitation.
    /// - If `file_actions_per_sidecar_hint` is `Some(0)`.
    /// - If the checkpoint write fails (e.g. I/O, parquet write). A `FileAlreadyExists` error is
    ///   not propagated; it returns [`CheckpointWriteResult::AlreadyExists`] instead. Note: this
    ///   also fires on the (unlikely) case of a sidecar UUID filename collision, where
    ///   it should ideally surface as an error. Tracked in
    ///   <https://github.com/delta-io/delta-kernel-rs/issues/2503>.
    ///
    /// Note:
    ///     - It is still possible that an existing checkpoint gets overwritten if that checkpoint
    ///       was written by a concurrent writer.
    ///     - This function uses [`crate::ParquetHandler::write_parquet_file`] and
    ///       [`crate::StorageHandler::head`], which may not be implemented by all engines. If you
    ///       are using the default engine, make sure to build it with the multi-threaded executor
    ///       if you want to use this method.
    ///
    /// [`CheckpointSpec`]: crate::checkpoint::CheckpointSpec
    ///
    /// Note: There is currently no public api for callers to determine whether a table supports V2
    /// checkpoints directly. Tracked in <https://github.com/delta-io/delta-kernel-rs/issues/2450>.
    #[instrument(
        parent = &self.span,
        name = "snap.checkpoint",
        skip_all,
        fields(report, operation_id = %MetricId::new(), version = self.version(), outcome, mode,
            duration_ns, size_in_bytes, num_add_files, num_remove_files, num_actions, num_sidecars,
            log_tail_input_duration_ns, checkpoint_input_duration_ns, reconciliation_duration_ns,
            stats_transform_duration_ns, output_preparation_duration_ns,
            num_actions_from_log_tail, num_actions_from_checkpoint,
            parquet_write_duration_ns, verification_duration_ns, bytes_written, num_sidecars_written),
        err
    )]
    pub fn checkpoint(
        self: &SnapshotRef,
        engine: &dyn Engine,
        spec: Option<&CheckpointSpec>,
    ) -> Result<(CheckpointWriteResult, SnapshotRef)> {
        let start = Instant::now();
        let span = tracing::Span::current();
        if self.log_segment.checkpoint_version == Some(self.log_segment.end_version) {
            info!(
                "Checkpoint already exists for snapshot version {}",
                self.version()
            );
            span.record("outcome", CheckpointWriteOutcome::AlreadyExists.as_ref());
            return Ok((CheckpointWriteResult::AlreadyExists, Arc::clone(self)));
        }
        info!(
            "Writing checkpoint for snapshot version {} with spec {:?}",
            self.version(),
            spec
        );

        // Reject before validating `spec` so this error wins regardless of the requested format.
        ensure_standalone_checkpoint_supported(self.table_configuration())?;

        let v2_supported = self
            .table_configuration()
            .is_feature_supported(&TableFeature::V2Checkpoint);
        match spec {
            Some(CheckpointSpec::V2(cfg)) => {
                if !v2_supported {
                    return Err(Error::Kernel(KernelError::checkpoint_write(
                        "CheckpointSpec::V2 requires the v2Checkpoint table feature to be supported",
                    )));
                }
                if let V2CheckpointConfig::WithSidecar {
                    file_actions_per_sidecar_hint: Some(0),
                } = cfg
                {
                    return Err(Error::Kernel(KernelError::checkpoint_write(
                        "file_actions_per_sidecar_hint must be greater than 0",
                    )));
                }
            }
            Some(CheckpointSpec::V1) if v2_supported => {
                // TODO: remove this once we support writing V1 checkpoints even if table supports
                // v2Checkpoint See <https://github.com/delta-io/delta-kernel-rs/issues/2454>.
                return Err(Error::Kernel(KernelError::unsupported(
                    "Kernel does not support writing V1 checkpoints when the table supports v2Checkpoint",
                )));
            }
            _ => {}
        }

        let mode = match spec {
            Some(CheckpointSpec::V2(V2CheckpointConfig::WithSidecar { .. })) => {
                CheckpointWriteMode::V2WithSidecars
            }
            _ if v2_supported => CheckpointWriteMode::V2WithoutSidecars,
            _ => CheckpointWriteMode::V1,
        };
        span.record("mode", mode.as_ref());

        let metrics = crate::checkpoint::metrics::CheckpointMetrics::new(&span);
        let _metrics_report = metrics.report_on_drop(span.clone());
        let writer = Arc::clone(self).create_checkpoint_writer(engine)?;

        let write_result = match spec {
            Some(CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
                file_actions_per_sidecar_hint,
            })) => {
                let hint =
                    file_actions_per_sidecar_hint.unwrap_or(DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT);
                writer.write_v2_checkpoint_with_sidecars(engine, hint, metrics.clone())
            }
            _ => writer.write_checkpoint_without_sidecars(engine, metrics.clone()),
        };

        let info = match write_result {
            Ok(info) => info,
            Err(error) if matches!(&error, Error::Kernel(kernel_error) if matches!(kernel_error.without_backtrace(), KernelError::FileAlreadyExists(_))) =>
            {
                // NOTE: Per write_parquet_file's documentation, it should silently overwrite
                // existing files, so we log a warning but still return the correct result.
                warn!(
                    "ParquetHandler::write_parquet_file unexpectedly failed on \
                    FileAlreadyExists for version {}",
                    self.version()
                );
                span.record("outcome", CheckpointWriteOutcome::AlreadyExists.as_ref());
                return Ok((CheckpointWriteResult::AlreadyExists, Arc::clone(self)));
            }
            Err(error) => return Err(error),
        };

        // Freeze duration before hint publication. ReportGeneratorLayer waits for the final API
        // result, so hint and snapshot errors retain the checkpoint data duration.
        span.record(
            "duration_ns",
            u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
        );
        // TODO(#3828): Report separate outcome and duration metrics for `_last_checkpoint`
        // publication.
        writer.finalize(engine, &info.last_checkpoint_stats)?;

        let checkpoint_log_path = ParsedLogPath::new(info.file_meta).ok_or_else(|| {
            KernelError::internal_error("Checkpoint path could not be parsed as a log path")
        })?;
        let checkpoint_type = match mode {
            CheckpointWriteMode::NotAttempted => {
                return Err(KernelError::internal_error(
                    "a successful checkpoint write must select a checkpoint mode",
                )
                .into());
            }
            CheckpointWriteMode::V1 => SelectedCheckpointType::V1,
            CheckpointWriteMode::V2WithoutSidecars | CheckpointWriteMode::V2WithSidecars => {
                SelectedCheckpointType::V2
            }
        };
        let new_log_segment = self
            .log_segment
            .try_new_with_checkpoint(checkpoint_log_path)?;
        // Carry only an at-version CRC forward: the checkpoint drops the commits below it, so a
        // stale base could no longer be advanced over them.
        let mut new_snapshot = Snapshot::new_with_crc(
            new_log_segment,
            self.table_configuration().clone(),
            self.crc_at_version().cloned(),
            self.built_as_latest,
            false, /* skipped_new_checkpoints */
        )?;
        new_snapshot.retained_checkpoint_type = Some(checkpoint_type);
        let new_snapshot = Arc::new(new_snapshot);
        span.record(
            "size_in_bytes",
            info.last_checkpoint_stats.size_in_bytes as u64,
        );
        span.record(
            "num_add_files",
            info.last_checkpoint_stats.num_of_add_files as u64,
        );
        span.record("num_remove_files", info.num_remove_files);
        span.record("num_actions", info.last_checkpoint_stats.num_actions as u64);
        span.record("num_sidecars", info.num_sidecars);
        Ok((CheckpointWriteResult::Written, new_snapshot))
    }

    /// Publishes all catalog commits at this table version. Applicable only to catalog-managed
    /// tables. This method is a no-op for filesystem-managed tables with no catalog commits to
    /// publish.
    ///
    /// Publishing copies ratified catalog commits to the Delta log as published Delta files,
    /// reducing catalog storage requirements and enabling some table maintenance operations,
    /// like checkpointing.
    ///
    /// The returned snapshot uses published paths for commits known to be published, even when
    /// no new commits need copying. Each replaced reference carries the published file's size and
    /// modification time, read from storage.
    ///
    /// The input snapshot keeps its original paths. Use the returned snapshot for reads after
    /// staged commit files are removed.
    ///
    /// # Parameters
    ///
    /// - `engine`: The engine to use for publishing commits
    ///
    /// # Errors
    ///
    /// Returns an error if publication or reading the published files' metadata fails, or if there
    /// are catalog commits that need publishing but the table or committer don't support
    /// publishing. Publication may have succeeded even if a metadata read fails.
    ///
    /// # See Also
    ///
    /// - [`Committer::publish`]
    #[instrument(parent = &self.span, name = "snap.publish", skip_all, err,
        fields(report, operation_id = %MetricId::new(),
            is_catalog_managed = self.table_configuration().is_catalog_managed(),
            table_id = self.table_configuration().metadata().id(),
            table_path = self.table_root().as_str(),
            outcome, num_commits_submitted = 0u64, num_metadata_lookups = 0u64,
            committer_duration_ns, committer_outcome,
            snapshot_reference_update_duration_ns, snapshot_reference_update_outcome))]
    pub fn publish(
        self: &SnapshotRef,
        engine: &dyn Engine,
        committer: &dyn Committer,
    ) -> Result<SnapshotRef> {
        self.table_configuration().ensure_no_load_only_features()?;
        let span = tracing::Span::current();
        let unpublished_catalog_commits = self.log_segment().get_unpublished_catalog_commits()?;

        let max_published_version = if unpublished_catalog_commits.is_empty() {
            if !self.table_configuration().is_catalog_managed() {
                span.record("outcome", PublishOutcome::NoOp.as_ref());
                return Ok(Arc::clone(self));
            }
            self.log_segment().listed.max_published_version
        } else {
            require!(
                unpublished_catalog_commits
                    .array_windows()
                    .all(|[a, b]| a.version() + 1 == b.version()),
                Error::Kernel(KernelError::generic(format!(
                    "Expected ordered and contiguous unpublished catalog commits. \
                 Got: {unpublished_catalog_commits:?}"
                )))
            );

            require!(
                self.table_configuration().is_catalog_managed(),
                Error::Kernel(KernelError::generic(
                    "There are catalog commits that need publishing, but the table is not catalog-managed.",
                ))
            );

            require!(
                committer.is_catalog_committer(),
                Error::Kernel(KernelError::generic(
                    "There are catalog commits that need publishing, but the committer is not a catalog committer.",
                ))
            );

            let publish_metadata =
                PublishMetadata::try_new(self.version(), unpublished_catalog_commits)?;

            span.record(
                "num_commits_submitted",
                publish_metadata.commits_to_publish().len() as u64,
            );
            record_publish_phase(&span, "committer_duration_ns", "committer_outcome", || {
                committer.publish(engine, publish_metadata)
            })?;
            Some(self.version())
        };

        let mut num_metadata_lookups = 0;
        let result: Result<_> = record_publish_phase(
            &span,
            "snapshot_reference_update_duration_ns",
            "snapshot_reference_update_outcome",
            || {
                let Some(log_segment) = self.log_segment().new_as_published(
                    engine,
                    max_published_version,
                    &mut num_metadata_lookups,
                )?
                else {
                    return Ok(None);
                };
                Ok(Some(Arc::new(Snapshot::new_with_crc(
                    log_segment,
                    self.table_configuration().clone(),
                    self.base_crc().cloned(),
                    self.built_as_latest,
                    self.skipped_new_checkpoints,
                )?)))
            },
        );
        span.record("num_metadata_lookups", num_metadata_lookups);
        match result? {
            Some(snapshot) => {
                span.record("outcome", PublishOutcome::Success.as_ref());
                Ok(snapshot)
            }
            None => {
                span.record("outcome", PublishOutcome::NoOp.as_ref());
                Ok(Arc::clone(self))
            }
        }
    }
}

fn record_publish_phase<T, E>(
    span: &tracing::Span,
    duration_field: &'static str,
    outcome_field: &'static str,
    run: impl FnOnce() -> KernelResult<T, E>,
) -> KernelResult<T, E> {
    let start = Instant::now();
    let result = run();
    let duration_ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
    let outcome = if result.is_ok() {
        PublishPhaseOutcome::Success
    } else {
        PublishPhaseOutcome::Fail
    };
    span.record(duration_field, duration_ns);
    span.record(outcome_field, outcome.as_ref());
    result
}

// TODO: unify this and lots of stuff in LogSegment tests and test_utils.
#[cfg(test)]
async fn commit(
    table_root: impl AsRef<str>,
    store: &crate::object_store::memory::InMemory,
    version: Version,
    commit: Vec<serde_json::Value>,
) {
    let commit_data = commit
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<String>>()
        .join("\n");
    test_utils::add_commit(table_root, store, version, commit_data)
        .await
        .unwrap();
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::error::Error as StdError;
    use std::num::NonZeroU64;
    use std::path::PathBuf;
    use std::sync::Arc;

    use bytes::Bytes;
    use rstest::rstest;
    use serde_json::json;
    use test_utils::table_builder::{
        FeatureSet, LogState, TestTableBuilder, VersionTarget, checkpoint_json_stats, unpartitioned,
    };
    use test_utils::{add_commit, delta_path_for_version};

    use super::{commit, *};
    use crate::actions::{DomainMetadata, Protocol};
    use crate::arrow::array::StringArray;
    use crate::arrow::record_batch::RecordBatch;
    use crate::committer::{CommitMetadata, CommitResponse, FileSystemCommitter};
    use crate::engine::CountingEngine;
    use crate::engine::arrow_data::ArrowEngineData;
    use crate::engine::sync::SyncEngine;
    use crate::last_checkpoint_hint::LastCheckpointHint;
    use crate::log_segment::LogSegment;
    use crate::log_segment_files::{DEFAULT_CHECKPOINT_SEARCH_BATCH_SIZE, LogSegmentFiles};
    use crate::metrics::PublishPhaseOutcome::{Fail, Success};
    use crate::metrics::{
        MetricEvent, PublishCompleted, PublishOutcome, PublishPhaseOutcome,
        SnapshotLoadMetricContext, TableType,
    };
    use crate::object_store::ObjectStoreExt as _;
    use crate::object_store::memory::InMemory;
    use crate::object_store::path::Path;
    use crate::parquet::arrow::ArrowWriter;
    use crate::path::{LogPathFileType, ParsedLogPath};
    use crate::schema::{DataType, StructField, StructType, schema, schema_ref};
    use crate::table_features::{
        TABLE_FEATURES_MIN_READER_VERSION, TABLE_FEATURES_MIN_WRITER_VERSION,
    };
    use crate::table_properties::ENABLE_IN_COMMIT_TIMESTAMPS;
    use crate::transaction::create_table::create_table;
    use crate::unit_test_utils::{
        Action, CapturingReporter, MockProtocolBuilder, MockTableConfigurationBuilder,
        assert_kernel_error, assert_result_error_with_message, create_log_path,
        install_thread_local_metrics_reporter, metadata_action, serialize_actions,
        string_array_to_engine_data,
    };
    use crate::utils::FoldWithOption as _;
    use crate::{DeltaErrorCondition, Error, FilteredEngineData, KernelError, Result};

    /// Records publication requests and can fail before or after writing the first destination.
    #[derive(Default)]
    struct RecordingPublishCommitter {
        calls: RefCell<Vec<Vec<Version>>>,
        fail_once: Cell<bool>,
        publish_first_before_failure: bool,
    }

    impl Committer for RecordingPublishCommitter {
        fn commit(
            &self,
            _: &dyn Engine,
            _: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
            _: CommitMetadata,
        ) -> Result<CommitResponse> {
            panic!("publication must not commit a transaction")
        }

        fn is_catalog_committer(&self) -> bool {
            true
        }

        fn publish(&self, engine: &dyn Engine, metadata: PublishMetadata) -> KernelResult<()> {
            self.calls.borrow_mut().push(
                metadata
                    .commits_to_publish()
                    .iter()
                    .map(|commit| commit.version())
                    .collect(),
            );
            assert_eq!(metadata.publish_version(), 2);
            if self.fail_once.replace(false) {
                if self.publish_first_before_failure {
                    engine.storage_handler().put(
                        metadata.commits_to_publish()[0].published_location(),
                        Bytes::from_static(b"partially published"),
                        false,
                    )?;
                }
                return Err(KernelError::generic("injected publication failure"));
            }
            Ok(())
        }
    }

    /// Builds a version 2 snapshot with checkpoint 0 and staged commits 1 and 2, without I/O.
    fn snapshot_with_staged_commits(
        max_published_version: Option<Version>,
        crc_version: Option<Version>,
        observed_crc: bool,
    ) -> SnapshotRef {
        let table_root = Url::parse("memory:///publication/").unwrap();
        let commits: Vec<_> = [1, 2]
            .into_iter()
            .map(|version| {
                let mut commit = ParsedLogPath::create_parsed_staged_commit(&table_root, version);
                commit.location.size = 100 + version;
                commit.location.last_modified = 1000 + version as i64;
                commit
            })
            .collect();
        let checkpoint = create_log_path(
            "memory:///publication/_delta_log/00000000000000000000.checkpoint.parquet",
        );
        let segment = LogSegment::try_new(
            LogSegmentFiles {
                latest_commit_file: commits.last().cloned(),
                ascending_commit_files: commits,
                checkpoint_parts: vec![checkpoint],
                latest_crc_file: observed_crc
                    .then(|| ParsedLogPath::create_parsed_crc(&table_root, 0)),
                max_published_version,
                ..Default::default()
            },
            table_root.join("_delta_log/").unwrap(),
            Some(2),
            Some(LastCheckpointHint {
                version: 0,
                size: 17,
                ..Default::default()
            }),
        )
        .unwrap();
        let configuration = MockTableConfigurationBuilder::new()
            .with_table_root(&table_root)
            .with_version(2)
            .with_properties([(ENABLE_IN_COMMIT_TIMESTAMPS, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([
                        TableFeature::CatalogManaged,
                        TableFeature::InCommitTimestamp,
                    ])
                    .build(),
            )
            .build();
        let crc = crc_version.map(|version| {
            Arc::new(Crc {
                version,
                metadata: configuration.metadata().clone(),
                protocol: configuration.protocol().clone(),
                ..Default::default()
            })
        });
        Arc::new(Snapshot::new_with_crc(segment, configuration, crc, true, true).unwrap())
    }

    fn engine_with_published_commits() -> SyncEngine {
        let engine = SyncEngine::in_memory();
        let storage = engine.storage_handler();
        for version in [1, 2] {
            let location = Url::parse(&format!(
                "memory:///publication/_delta_log/{version:020}.json"
            ))
            .unwrap();
            storage
                .put(&location, Bytes::from(vec![b' '; version]), false)
                .unwrap();
        }
        engine
    }

    fn assert_published_references_match_storage(snapshot: &Snapshot, engine: &dyn Engine) {
        let listed = &snapshot.log_segment().listed;
        let storage = engine.storage_handler();
        for file in listed
            .ascending_commit_files
            .iter()
            .chain(listed.latest_commit_file.iter())
        {
            assert_eq!(file.file_type, LogPathFileType::Commit);
            assert_eq!(
                file.location,
                storage.head(&file.location.location).unwrap()
            );
        }
    }

    fn latest_publish_report(
        reporter: &CapturingReporter,
        expected_count: usize,
    ) -> PublishCompleted {
        let reports: Vec<_> = reporter
            .events()
            .into_iter()
            .filter_map(|event| match event {
                MetricEvent::PublishCompleted(event) => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(reports.len(), expected_count);
        let report = reports.last().unwrap().clone();
        assert_ne!(report.ctx.operation_id, MetricId::nil());
        for phase in [
            report.committer_phase_metrics,
            report.snapshot_reference_update_phase_metrics,
        ]
        .into_iter()
        .flatten()
        {
            assert!(phase.duration <= report.duration);
        }
        report
    }

    fn assert_phase_outcomes(
        report: &PublishCompleted,
        committer: Option<PublishPhaseOutcome>,
        reference_update: Option<PublishPhaseOutcome>,
    ) {
        assert_eq!(
            report.committer_phase_metrics.map(|phase| phase.outcome),
            committer
        );
        assert_eq!(
            report
                .snapshot_reference_update_phase_metrics
                .map(|phase| phase.outcome),
            reference_update
        );
    }

    #[rstest]
    #[case::both_commits_need_publishing(None, vec![vec![1, 2]])]
    #[case::commit_2_needs_publishing(Some(1), vec![vec![2]])]
    #[case::all_commits_already_published(Some(2), vec![])]
    fn test_publish_replaces_staged_paths_and_preserves_snapshot_metadata(
        #[case] max_published_version: Option<Version>,
        #[case] expected_calls: Vec<Vec<Version>>,
        #[values(None, Some(0), Some(2))] crc_version: Option<Version>,
        #[values(false, true)] observed_crc: bool,
    ) {
        // GIVEN: staged paths for commits 1 and 2, with publication recorded for neither,
        // one, or both commits.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let source = snapshot_with_staged_commits(max_published_version, crc_version, observed_crc);
        let engine = engine_with_published_commits();
        let original_segment = source.log_segment().clone();
        let committer = RecordingPublishCommitter::default();

        // WHEN: publish the remaining commits and return a snapshot with published paths.
        let published = source.publish(&engine, &committer).unwrap();

        // THEN: request publication only for unpublished commits; keep version, metadata, and CRC.
        let report = latest_publish_report(&reporter, 1);
        assert_eq!(report.outcome, PublishOutcome::Success);
        assert_eq!(report.table_type, TableType::CatalogManaged);
        assert_eq!(
            report.num_commits_submitted,
            expected_calls.iter().map(Vec::len).sum::<usize>() as u64
        );
        assert_eq!(report.num_metadata_lookups, 2);
        assert_phase_outcomes(
            &report,
            (!expected_calls.is_empty()).then_some(Success),
            Some(Success),
        );
        assert_eq!(*committer.calls.borrow(), expected_calls);
        assert_eq!(published.version(), source.version());
        assert_eq!(
            published.table_configuration(),
            source.table_configuration()
        );
        assert_eq!(published.built_as_latest, source.built_as_latest);
        assert_eq!(
            published.skipped_new_checkpoints,
            source.skipped_new_checkpoints
        );
        let actual = published.log_segment();
        assert_eq!(actual.listed.max_published_version, Some(2));
        assert_eq!(
            actual.checkpoint_version,
            original_segment.checkpoint_version
        );
        assert_eq!(
            actual.listed.checkpoint_parts,
            original_segment.listed.checkpoint_parts
        );
        assert_eq!(
            actual.last_checkpoint_metadata,
            original_segment.last_checkpoint_metadata
        );
        assert_eq!(
            actual.listed.latest_crc_file,
            original_segment.listed.latest_crc_file
        );
        assert_eq!(
            actual
                .listed
                .ascending_commit_files
                .iter()
                .map(|file| file.version)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            actual.listed.latest_commit_file.as_ref(),
            actual.listed.ascending_commit_files.last()
        );
        assert_published_references_match_storage(&published, &engine);
        match (published.base_crc(), source.base_crc()) {
            (Some(actual), Some(expected)) => assert!(Arc::ptr_eq(actual, expected)),
            (None, None) => {}
            _ => panic!("publication changed the retained CRC"),
        }
        assert_eq!(published.crc_at_version().is_some(), crc_version == Some(2));
        assert_eq!(source.log_segment(), &original_segment);

        // Publishing the returned snapshot again must neither copy files nor create a new snapshot.
        let counting = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
        let repeated = published.publish(&counting, &committer).unwrap();
        assert!(Arc::ptr_eq(&published, &repeated));
        assert_eq!(*committer.calls.borrow(), expected_calls);
    }

    /// At version 2, checkpoint 2 supplies all log actions, leaving `ascending_commit_files` empty.
    /// `latest_commit_file` still names staged commit 2 because timestamp reads need `commitInfo`.
    /// `publish()` must replace that path when version 2 is published, even with no commits to
    /// copy.
    #[rstest]
    fn test_publish_with_checkpoint_at_snapshot_version(
        #[values(None, Some(0), Some(1), Some(2))] published_through: Option<Version>,
    ) {
        // GIVEN: checkpoint 2 and a staged latest_commit_file, with no at-version CRC.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let source = snapshot_with_staged_commits(published_through, None, false);
        let engine = engine_with_published_commits();
        let segment = source
            .log_segment()
            .try_new_with_checkpoint(create_log_path(
                "memory:///publication/_delta_log/00000000000000000002.checkpoint.parquet",
            ))
            .unwrap();
        let source = Arc::new(
            Snapshot::new_with_crc(
                segment,
                source.table_configuration().clone(),
                None,
                false,
                false,
            )
            .unwrap(),
        );
        let original_segment = source.log_segment().clone();
        let engine = CountingEngine::new(Arc::new(engine));

        // WHEN: publish with nothing left in ascending_commit_files to copy.
        let result = source
            .publish(&engine, &FileSystemCommitter::new())
            .unwrap();
        if published_through != Some(2) {
            engine.assert_no_io();
        }

        // THEN: replace latest_commit_file only if version 2 is known to be published.
        let report = latest_publish_report(&reporter, 1);
        assert_eq!(
            report.outcome,
            if published_through == Some(2) {
                PublishOutcome::Success
            } else {
                PublishOutcome::NoOp
            }
        );
        assert_eq!(report.num_commits_submitted, 0);
        assert_eq!(
            report.num_metadata_lookups,
            u64::from(published_through == Some(2))
        );
        assert_phase_outcomes(&report, None, Some(Success));
        assert!(
            result
                .log_segment()
                .listed
                .ascending_commit_files
                .is_empty()
        );
        assert_eq!(
            result.log_segment().listed.max_published_version,
            published_through
        );
        let latest = result
            .log_segment()
            .listed
            .latest_commit_file
            .as_ref()
            .unwrap();
        if published_through == Some(2) {
            assert_published_references_match_storage(&result, &engine);
            result.log_segment().validate_published().unwrap();
        } else {
            assert_eq!(latest.file_type, LogPathFileType::StagedCommit);
            assert!(result.log_segment().validate_published().is_err());
            assert!(Arc::ptr_eq(&source, &result));
        }
        assert_eq!(source.log_segment(), &original_segment);
    }

    #[test]
    fn test_publish_retry_after_committer_failure() {
        // GIVEN: commit 1 is published, and the committer fails its first attempt to publish 2.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let source = snapshot_with_staged_commits(Some(1), Some(0), true);
        let engine = CountingEngine::new(Arc::new(engine_with_published_commits()));
        let original_segment = source.log_segment().clone();
        let committer = RecordingPublishCommitter {
            fail_once: Cell::new(true),
            ..Default::default()
        };

        // WHEN: publication fails.
        let result = source.publish(&engine, &committer);

        // THEN: report the failure and leave the input snapshot unchanged.
        let report = latest_publish_report(&reporter, 1);
        assert_eq!(report.outcome, PublishOutcome::Fail);
        assert_eq!(report.num_commits_submitted, 1);
        assert_eq!(report.num_metadata_lookups, 0);
        assert_phase_outcomes(&report, Some(Fail), None);
        assert_result_error_with_message(result, "injected publication failure");
        assert_eq!(source.log_segment(), &original_segment);
        engine.assert_no_io();

        // WHEN: retry publication from the same input snapshot.
        let result = source.publish(&engine, &committer).unwrap();

        // THEN: retry commit 2 and return published paths for both commits.
        let retry_report = latest_publish_report(&reporter, 2);
        assert_eq!(retry_report.outcome, PublishOutcome::Success);
        assert_eq!(retry_report.num_commits_submitted, 1);
        assert_eq!(retry_report.num_metadata_lookups, 2);
        assert_phase_outcomes(&retry_report, Some(Success), Some(Success));
        assert_ne!(report.ctx.operation_id, retry_report.ctx.operation_id);
        assert_eq!(*committer.calls.borrow(), vec![vec![2], vec![2]]);
        assert_eq!(result.log_segment().listed.max_published_version, Some(2));
        assert_published_references_match_storage(&result, &engine);
        assert_eq!(source.log_segment(), &original_segment);
    }

    #[test]
    fn test_publish_committer_error_retains_full_batch_after_partial_publication() {
        // GIVEN: two unpublished commits and a committer that writes one destination then fails.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let source = snapshot_with_staged_commits(None, None, false);
        let engine = SyncEngine::in_memory();
        let committer = RecordingPublishCommitter {
            fail_once: Cell::new(true),
            publish_first_before_failure: true,
            ..Default::default()
        };

        // WHEN: the committer returns an error after publishing only commit 1.
        let result = source.publish(&engine, &committer);

        // THEN: the report retains the full request and excludes the skipped reference update.
        assert_result_error_with_message(result, "injected publication failure");
        let report = latest_publish_report(&reporter, 1);
        assert_eq!(report.outcome, PublishOutcome::Fail);
        assert_eq!(report.num_commits_submitted, 2);
        assert_eq!(report.num_metadata_lookups, 0);
        assert_phase_outcomes(&report, Some(Fail), None);
        let storage = engine.storage_handler();
        let log_root = &source.log_segment().log_root;
        assert!(
            storage
                .head(&log_root.join("00000000000000000001.json").unwrap())
                .is_ok()
        );
        assert!(
            storage
                .head(&log_root.join("00000000000000000002.json").unwrap())
                .is_err()
        );
        assert_eq!(source.log_segment().listed.max_published_version, None);
    }

    #[test]
    fn test_publish_snapshot_construction_failure_retains_completed_lookups() {
        // GIVEN: an inconsistent retained CRC that fails returned-snapshot validation.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let mut source = snapshot_with_staged_commits(None, None, false);
        Arc::get_mut(&mut source).unwrap().crc = SnapshotCrc::try_new(
            Some(Arc::new(Crc {
                version: 3,
                ..Default::default()
            })),
            3,
            Some(0),
        )
        .unwrap();
        let engine = engine_with_published_commits();

        // WHEN: the committer and both HEAD requests succeed, then snapshot construction fails.
        let result = source.publish(&engine, &RecordingPublishCommitter::default());

        // THEN: the reference-update phase includes snapshot construction and retains its work.
        assert_result_error_with_message(result, "CRC version 3 is ahead of snapshot version 2");
        let report = latest_publish_report(&reporter, 1);
        assert_eq!(report.outcome, PublishOutcome::Fail);
        assert_eq!(report.num_commits_submitted, 2);
        assert_eq!(report.num_metadata_lookups, 2);
        assert_phase_outcomes(&report, Some(Success), Some(Fail));
    }

    #[rstest]
    #[case::after_committer_success(Some(1), 1)]
    #[case::already_published(Some(2), 0)]
    fn test_publish_retry_after_missing_published_file(
        #[case] max_published_version: Option<Version>,
        #[case] calls_per_attempt: usize,
    ) {
        // GIVEN: commit 1 exists, but commit 2 is missing from storage.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let source = snapshot_with_staged_commits(max_published_version, None, false);
        let engine = engine_with_published_commits();
        let original_segment = source.log_segment().clone();
        let destination = original_segment
            .log_root
            .join("00000000000000000002.json")
            .unwrap();
        let storage = engine.storage_handler();
        storage.delete(&destination).unwrap();
        let committer = RecordingPublishCommitter::default();

        // WHEN: resolve the published references while commit 2 is missing.
        let result = source.publish(&engine, &committer);

        // THEN: report the missing file and leave the original segment unchanged.
        let report = latest_publish_report(&reporter, 1);
        assert_eq!(report.outcome, PublishOutcome::Fail);
        assert_eq!(report.num_commits_submitted, calls_per_attempt as u64);
        assert_eq!(report.num_metadata_lookups, 2);
        assert_phase_outcomes(
            &report,
            (calls_per_attempt > 0).then_some(Success),
            Some(Fail),
        );
        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::FileNotFound(_)))
        ));
        assert_eq!(*committer.calls.borrow(), vec![vec![2]; calls_per_attempt]);
        assert_eq!(source.log_segment(), &original_segment);

        // WHEN: restore commit 2 and retry from the same snapshot.
        storage
            .put(&destination, Bytes::from_static(b"published"), false)
            .unwrap();
        let published = source.publish(&engine, &committer).unwrap();

        // THEN: return destination metadata, repeating publication if it was needed.
        let retry_report = latest_publish_report(&reporter, 2);
        assert_eq!(retry_report.outcome, PublishOutcome::Success);
        assert_eq!(retry_report.num_metadata_lookups, 2);
        assert_ne!(report.ctx.operation_id, retry_report.ctx.operation_id);
        assert_published_references_match_storage(&published, &engine);
        assert_eq!(
            *committer.calls.borrow(),
            vec![vec![2]; 2 * calls_per_attempt]
        );
    }

    #[rstest]
    #[case::filesystem_table(false, true, "table is not catalog-managed")]
    #[case::filesystem_committer(true, false, "committer is not a catalog committer")]
    fn test_publish_rejects_unsupported_table_or_committer(
        #[case] catalog_managed: bool,
        #[case] catalog_committer: bool,
        #[case] error: &str,
    ) {
        // GIVEN: commit 2 needs publishing, with a non-catalog table or FileSystemCommitter.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let mut source = snapshot_with_staged_commits(Some(1), None, false);
        if !catalog_managed {
            Arc::get_mut(&mut source).unwrap().table_configuration =
                MockTableConfigurationBuilder::new()
                    .with_table_root("memory:///publication/")
                    .with_version(2)
                    .build();
        }
        let recording = RecordingPublishCommitter::default();
        let filesystem = FileSystemCommitter::new();
        let committer: &dyn Committer = if catalog_committer {
            &recording
        } else {
            &filesystem
        };
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));

        // WHEN: attempt to publish the snapshot.
        let result = source.publish(&engine, committer);

        // THEN: reject the unsupported table or committer before copying any files.
        let report = latest_publish_report(&reporter, 1);
        assert_eq!(report.outcome, PublishOutcome::Fail);
        assert_eq!(
            report.table_type,
            TableType::from_catalog_managed(catalog_managed)
        );
        assert_eq!(report.num_commits_submitted, 0);
        assert_eq!(report.num_metadata_lookups, 0);
        assert_phase_outcomes(&report, None, None);
        assert_result_error_with_message(result, error);
        assert!(recording.calls.borrow().is_empty());
    }

    #[rstest]
    #[case::gap(true, "ordered and contiguous")]
    #[case::missing_snapshot_version(false, "must end with snapshot version")]
    fn test_publish_rejects_missing_commit_versions(#[case] gap: bool, #[case] error: &str) {
        // GIVEN: a version 2 snapshot whose unpublished commit versions are [0, 2] or [1].
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let mut source = snapshot_with_staged_commits(None, None, false);
        let files = &mut Arc::get_mut(&mut source)
            .unwrap()
            .log_segment
            .listed
            .ascending_commit_files;
        if gap {
            files[0] = ParsedLogPath::create_parsed_staged_commit(
                &Url::parse("memory:///publication/").unwrap(),
                0,
            );
        } else {
            files.pop();
        }
        let committer = RecordingPublishCommitter::default();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));

        // WHEN: attempt to publish with a missing version or missing final commit.
        let result = source.publish(&engine, &committer);

        // THEN: reject the incomplete commit list before calling the committer.
        let report = latest_publish_report(&reporter, 1);
        assert_eq!(report.outcome, PublishOutcome::Fail);
        assert_eq!(report.num_commits_submitted, 0);
        assert_eq!(report.num_metadata_lookups, 0);
        assert_phase_outcomes(&report, None, None);
        assert_result_error_with_message(result, error);
        assert!(committer.calls.borrow().is_empty());
    }

    #[test]
    fn test_publish_returns_original_filesystem_snapshot() {
        // GIVEN: a filesystem-managed snapshot containing only published commit paths.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let mut source = snapshot_with_staged_commits(Some(2), None, false);
        let engine = engine_with_published_commits();
        let snapshot = Arc::get_mut(&mut source).unwrap();
        snapshot.table_configuration = MockTableConfigurationBuilder::new()
            .with_table_root("memory:///publication/")
            .with_version(2)
            .build();
        snapshot.log_segment = snapshot
            .log_segment
            .new_as_published(&engine, Some(2), &mut 0)
            .unwrap()
            .unwrap();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));

        // WHEN: call publish without any catalog commits to copy.
        let result = source
            .publish(&engine, &FileSystemCommitter::new())
            .unwrap();

        // THEN: return the original snapshot.
        let report = latest_publish_report(&reporter, 1);
        assert_eq!(report.outcome, PublishOutcome::NoOp);
        assert_eq!(report.table_type, TableType::PathBased);
        assert_eq!(report.num_commits_submitted, 0);
        assert_eq!(report.num_metadata_lookups, 0);
        assert_phase_outcomes(&report, None, None);
        assert!(Arc::ptr_eq(&source, &result));
    }

    /// Helper function to create a commitInfo action with optional ICT
    fn create_commit_info(timestamp: i64, ict: Option<i64>) -> serde_json::Value {
        let mut commit_info = json!({
            "timestamp": timestamp,
            "operation": "WRITE",
        });

        if let Some(ict_value) = ict {
            commit_info["inCommitTimestamp"] = json!(ict_value);
        }

        json!({
            "commitInfo": commit_info
        })
    }

    fn create_protocol(ict_enabled: bool, min_reader_version: Option<u32>) -> serde_json::Value {
        let reader_version = min_reader_version.unwrap_or(1);

        if ict_enabled {
            let mut protocol = json!({
                "protocol": {
                    "minReaderVersion": reader_version,
                    "minWriterVersion": TABLE_FEATURES_MIN_WRITER_VERSION,
                    "writerFeatures": ["inCommitTimestamp"]
                }
            });

            // Only include readerFeatures if minReaderVersion >= table-features minimum.
            if reader_version >= TABLE_FEATURES_MIN_READER_VERSION as u32 {
                protocol["protocol"]["readerFeatures"] = json!([]);
            }

            protocol
        } else {
            json!({
                "protocol": {
                    "minReaderVersion": reader_version,
                    "minWriterVersion": 2
                }
            })
        }
    }

    fn create_metadata(
        id: Option<&str>,
        schema_string: Option<&str>,
        created_time: Option<u64>,
        ict_config: Option<(String, String)>,
        ict_enabled_but_missing_version: bool,
    ) -> serde_json::Value {
        let config = if ict_enabled_but_missing_version {
            // Special case for testing ICT enabled but missing enablement info
            json!({
                "delta.enableInCommitTimestamps": "true"
            })
        } else if let Some((enablement_version, enablement_timestamp)) = ict_config {
            json!({
                "delta.enableInCommitTimestamps": "true",
                "delta.inCommitTimestampEnablementVersion": enablement_version,
                "delta.inCommitTimestampEnablementTimestamp": enablement_timestamp
            })
        } else {
            json!({})
        };

        json!({
            "metaData": {
                "id": id.unwrap_or("testId"),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": schema_string.unwrap_or("{\"type\":\"struct\",\"fields\":[{\"name\":\"value\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}"),
                "partitionColumns": [],
                "configuration": config,
                "createdTime": created_time.unwrap_or(1587968586154u64)
            }
        })
    }

    fn create_basic_commit(ict_enabled: bool, ict_config: Option<(String, String)>) -> String {
        let protocol = create_protocol(ict_enabled, None);
        let metadata = create_metadata(None, None, None, ict_config, false);
        format!("{protocol}\n{metadata}")
    }

    fn create_snapshot_with_commit_file_absent_from_log_segment(
        url: &Url,
        table_cfg: TableConfiguration,
    ) -> Result<Snapshot> {
        // Create a log segment with only checkpoint and no commit file (simulating scenario
        // where a checkpoint exists but the commit file has been cleaned up)
        let checkpoint_parts = vec![
            ParsedLogPath::new(crate::FileMeta {
                location: url
                    .join("_delta_log/00000000000000000000.checkpoint.parquet")
                    .map_err(KernelError::from)?,
                last_modified: 0,
                size: 100,
            })
            .unwrap(),
        ];

        let listed_files = LogSegmentFiles {
            checkpoint_parts,
            ..Default::default()
        };

        let log_segment = LogSegment::try_new(
            listed_files,
            url.join("_delta_log/").map_err(KernelError::from)?,
            Some(0),
            None,
        )?;

        Snapshot::new_with_crc(
            log_segment,
            table_cfg,
            None,  /* crc */
            false, /* built_as_latest */
            false, /* skipped_new_checkpoints */
        )
    }

    #[test]
    fn test_snapshot_read_metadata() {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let url = url::Url::from_directory_path(path).unwrap();

        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(url)
            .at_version(1)
            .build(&engine)
            .unwrap();

        let expected = Protocol::try_new_modern(["deletionVectors"], ["deletionVectors"]).unwrap();
        assert_eq!(snapshot.table_configuration().protocol(), &expected);

        let schema_string = r#"{"type":"struct","fields":[{"name":"value","type":"integer","nullable":true,"metadata":{}}]}"#;
        let expected: SchemaRef = serde_json::from_str(schema_string).unwrap();
        assert_eq!(snapshot.schema(), expected);
    }

    #[test]
    fn test_new_snapshot() {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let url = url::Url::from_directory_path(path).unwrap();

        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(url).build(&engine).unwrap();

        let expected = Protocol::try_new_modern(["deletionVectors"], ["deletionVectors"]).unwrap();
        assert_eq!(snapshot.table_configuration().protocol(), &expected);

        let schema_string = r#"{"type":"struct","fields":[{"name":"value","type":"integer","nullable":true,"metadata":{}}]}"#;
        let expected: SchemaRef = serde_json::from_str(schema_string).unwrap();
        assert_eq!(snapshot.schema(), expected);
    }

    #[test]
    fn test_read_table_with_missing_last_checkpoint() {
        // this table doesn't have a _last_checkpoint file
        let path = std::fs::canonicalize(PathBuf::from(
            "./tests/data/table-with-dv-small/_delta_log/",
        ))
        .unwrap();
        let url = url::Url::from_directory_path(path).unwrap();

        let engine = SyncEngine::new();
        let storage = engine.storage_handler();
        let cp = LastCheckpointHint::try_read(
            storage.as_ref(),
            &url,
            &SnapshotLoadMetricContext::for_test(),
        )
        .unwrap();
        assert!(cp.is_none());
    }

    fn valid_last_checkpoint() -> (Vec<u8>, LastCheckpointHint) {
        let checkpoint = LastCheckpointHint {
            version: 1,
            size: 8,
            size_in_bytes: Some(21857),
            ..Default::default()
        };
        let data = checkpoint.to_json_bytes();
        (data, checkpoint)
    }

    fn valid_last_checkpoint_with_tags() -> (Vec<u8>, LastCheckpointHint) {
        use std::collections::HashMap;

        let (_, base_checkpoint) = valid_last_checkpoint();

        let mut tags = HashMap::new();
        tags.insert(
            "author".to_string(),
            "test_read_table_with_last_checkpoint".to_string(),
        );
        tags.insert("environment".to_string(), "snapshot_tests".to_string());
        tags.insert("created_by".to_string(), "delta-kernel-rs".to_string());

        let checkpoint = LastCheckpointHint {
            tags: Some(tags),
            ..base_checkpoint
        };

        let data = checkpoint.to_json_bytes();
        (data, checkpoint)
    }

    #[tokio::test]
    async fn test_read_table_with_empty_last_checkpoint() {
        // in memory file system
        let store = Arc::new(InMemory::new());

        // do a _last_checkpoint file with "{}" as content
        let empty = "{}".as_bytes().to_vec();
        let invalid_path = Path::from("invalid/_last_checkpoint");

        store
            .put(&invalid_path, empty.into())
            .await
            .expect("put _last_checkpoint");

        let engine = SyncEngine::new_with_store(store);
        let storage = engine.storage_handler();
        let url = Url::parse("memory:///invalid/").expect("valid url");
        let invalid = LastCheckpointHint::try_read(
            storage.as_ref(),
            &url,
            &SnapshotLoadMetricContext::for_test(),
        )
        .expect("read last checkpoint");
        assert!(invalid.is_none())
    }

    #[tokio::test]
    async fn test_read_table_with_last_checkpoint() {
        // in memory file system
        let store = Arc::new(InMemory::new());

        // Define test cases: (path, data, expected_result)
        let (data, expected) = valid_last_checkpoint();
        let (data_with_tags, expected_with_tags) = valid_last_checkpoint_with_tags();
        let test_cases = vec![
            ("valid", data, Some(expected)),
            ("invalid", "invalid".as_bytes().to_vec(), None),
            ("valid_with_tags", data_with_tags, Some(expected_with_tags)),
        ];

        // Write all test files to the in memory file system
        for (path_prefix, data, _) in &test_cases {
            let path = Path::from(format!("{path_prefix}/_last_checkpoint"));
            store
                .put(&path, data.clone().into())
                .await
                .expect("put _last_checkpoint");
        }

        let engine = SyncEngine::new_with_store(store);
        let storage = engine.storage_handler();

        // Test reading all checkpoints from the in memory file system for cases where the data is
        // valid, invalid and valid with tags.
        for (path_prefix, _, expected_result) in test_cases {
            let url = Url::parse(&format!("memory:///{path_prefix}/")).expect("valid url");
            let result = LastCheckpointHint::try_read(
                storage.as_ref(),
                &url,
                &SnapshotLoadMetricContext::for_test(),
            )
            .expect("read last checkpoint");
            assert_eq!(result, expected_result);
        }
    }

    #[test_log::test]
    fn test_read_table_with_checkpoint() {
        let path = std::fs::canonicalize(PathBuf::from(
            "./tests/data/with_checkpoint_no_last_checkpoint/",
        ))
        .unwrap();
        let location = url::Url::from_directory_path(path).unwrap();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(location).build(&engine).unwrap();

        assert_eq!(snapshot.log_segment.listed.checkpoint_parts.len(), 1);
        assert_eq!(
            ParsedLogPath::new(
                snapshot.log_segment.listed.checkpoint_parts[0]
                    .location
                    .clone()
            )
            .unwrap()
            .version,
            2,
        );
        assert_eq!(snapshot.log_segment.listed.ascending_commit_files.len(), 1);
        assert_eq!(
            ParsedLogPath::new(
                snapshot.log_segment.listed.ascending_commit_files[0]
                    .location
                    .clone()
            )
            .unwrap()
            .version,
            3,
        );
    }

    #[tokio::test]
    async fn test_domain_metadata() -> Result<()> {
        let table_root = "memory:///test_table/";
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());

        let schema = schema! { nullable "id": INTEGER, nullable "val": STRING };
        // Keep the legacy protocol to exercise domain replay without a feature declaration.
        let actions = [
            Action::Protocol(Protocol::try_new_legacy(1, 1)?),
            metadata_action(
                "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
                &schema,
                1587968585495,
            ),
            Action::DomainMetadata(DomainMetadata::new(
                "domain1".into(),
                "domain1_commit0".into(),
            )),
            Action::DomainMetadata(DomainMetadata::new(
                "domain2".into(),
                "domain2_commit0".into(),
            )),
            Action::DomainMetadata(DomainMetadata::new(
                "domain3".into(),
                "domain3_commit0".into(),
            )),
        ];
        add_commit(table_root, store.as_ref(), 0, serialize_actions(actions))
            .await
            .unwrap();

        let actions = [
            Action::DomainMetadata(DomainMetadata::remove(
                "domain1".into(),
                "domain1_commit1".into(),
            )),
            Action::DomainMetadata(DomainMetadata::new(
                "domain2".into(),
                "domain2_commit1".into(),
            )),
            Action::DomainMetadata(DomainMetadata::new(
                "delta.domain3".into(),
                "domain3_commit1".into(),
            )),
        ];
        add_commit(table_root, store.as_ref(), 1, serialize_actions(actions))
            .await
            .unwrap();

        let snapshot = Snapshot::builder_for(table_root).build(&engine)?;

        assert_eq!(
            snapshot.get_domain_metadata("domain1", &engine, None)?,
            None
        );
        assert_eq!(
            snapshot.get_domain_metadata("domain2", &engine, None)?,
            Some("domain2_commit1".to_string())
        );
        assert_eq!(
            snapshot.get_domain_metadata("domain3", &engine, None)?,
            Some("domain3_commit0".to_string())
        );
        let err = snapshot
            .get_domain_metadata("delta.domain3", &engine, None)
            .unwrap_err();
        assert!(matches!(err, KernelError::Generic(msg) if
                msg == "User DomainMetadata are not allowed to use system-controlled 'delta.*' domain"));

        assert_eq!(
            snapshot.get_domain_metadata_internal("delta.domain3", &engine, None)?,
            Some("domain3_commit1".to_string())
        );

        let mut metadata = snapshot.get_all_domain_metadata(&engine, None)?;
        metadata.sort_by(|a, b| a.domain().cmp(b.domain()));

        let mut expected = vec![
            DomainMetadata::new("domain2".to_string(), "domain2_commit1".to_string()),
            DomainMetadata::new("domain3".to_string(), "domain3_commit0".to_string()),
        ];
        expected.sort_by(|a, b| a.domain().cmp(b.domain()));

        assert_eq!(metadata, expected);

        Ok(())
    }

    #[rstest]
    #[case::enabled_without_assigned_ids(
        r#"{"rowIdHighWaterMark":-1}"#,
        Some(crate::ROW_TRACKING_INITIAL_HIGH_WATER_MARK),
        None,
        "memory:///test_row_tracking_high_water_mark_empty/"
    )]
    #[case::malformed_configuration(
        "{not-json",
        None,
        Some("key must be a string"),
        "memory:///test_row_tracking_high_water_mark_malformed/"
    )]
    #[tokio::test]
    async fn test_get_row_tracking_high_water_mark(
        #[case] configuration: &str,
        #[case] expected: Option<i64>,
        #[case] expected_error: Option<&str>,
        #[case] table_root: &str,
    ) -> Result<()> {
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());
        commit(
            table_root,
            store.as_ref(),
            0,
            vec![
                json!({
                    "protocol": {
                        "minReaderVersion": 1,
                        "minWriterVersion": 7,
                        "writerFeatures": ["domainMetadata", "rowTracking"]
                    }
                }),
                json!({
                    "metaData": {
                        "id": "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
                        "format": { "provider": "parquet", "options": {} },
                        "schemaString": r#"{"type":"struct","fields":[]}"#,
                        "partitionColumns": [],
                        "configuration": { "delta.enableRowTracking": "true" },
                        "createdTime": 1587968585495i64
                    }
                }),
                json!({
                    "domainMetadata": {
                        "domain": "delta.rowTracking",
                        "configuration": configuration,
                        "removed": false
                    }
                }),
            ],
        )
        .await;

        let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
        let result = snapshot.get_row_tracking_high_water_mark(&engine, None);
        if let Some(expected_error) = expected_error {
            assert_result_error_with_message(result, expected_error);
        } else {
            assert_eq!(result?, expected);
        }

        Ok(())
    }

    #[test]
    #[ignore = "log compaction disabled (#2337)"]
    fn test_log_compaction_writer() {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let url = url::Url::from_directory_path(path).unwrap();

        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(url).build(&engine).unwrap();

        // Test creating a log compaction writer
        let writer = snapshot.clone().log_compaction_writer(0, 1).unwrap();
        let path = writer.compaction_path();

        // Verify the path format is correct
        let expected_filename = "00000000000000000000.00000000000000000001.compacted.json";
        assert!(path.to_string().ends_with(expected_filename));

        // Test invalid version range (start >= end)
        let result = snapshot.clone().log_compaction_writer(2, 1);
        assert_result_error_with_message(result, "Invalid version range");

        // Test equal version range (also invalid)
        let result = snapshot.log_compaction_writer(1, 1);
        assert_result_error_with_message(result, "Invalid version range");
    }

    // TODO(#2337): remove this test when log compaction is re-enabled.
    #[test]
    fn test_log_compaction_writer_unsupported() {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let url = url::Url::from_directory_path(path).unwrap();

        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(url).build(&engine).unwrap();

        let result = snapshot.log_compaction_writer(0, 1);
        assert_result_error_with_message(result, "not currently supported");
    }

    #[tokio::test]
    async fn test_timestamp_with_ict_disabled() -> KernelResult<(), Box<dyn std::error::Error>> {
        let store = Arc::new(InMemory::new());
        let table_root = "memory://test/";
        let engine = SyncEngine::new_with_store(store.clone());

        // Create a basic commit without ICT enabled
        let commit0 = create_basic_commit(false, None);
        add_commit(table_root, store.as_ref(), 0, commit0).await?;

        let snapshot = Snapshot::builder_for(table_root).build(&engine)?;

        // When ICT is disabled, get_timestamp should return None
        let result = snapshot.get_in_commit_timestamp(&engine)?;
        assert_eq!(result, None);

        Ok(())
    }

    #[tokio::test]
    async fn test_timestamp_with_ict_enablement_timeline()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let store = Arc::new(InMemory::new());
        let table_root = "memory://test/";
        let engine = SyncEngine::new_with_store(store.clone());

        // Create initial commit without ICT
        let commit0 = create_basic_commit(false, None);
        add_commit(table_root, store.as_ref(), 0, commit0).await?;

        // Create commit that enables ICT (version 1 = enablement version)
        let commit1 =
            create_basic_commit(true, Some(("1".to_string(), "1587968586154".to_string())));
        add_commit(table_root, store.as_ref(), 1, commit1).await?;

        // Create commit with ICT enabled
        let expected_timestamp = 1587968586200i64;
        let commit2 = format!(
            r#"{{"commitInfo":{{"timestamp":1587968586154,"inCommitTimestamp":{expected_timestamp},"operation":"WRITE"}}}}"#,
        );
        add_commit(table_root, store.as_ref(), 2, commit2.to_string()).await?;

        // Read snapshot at version 0 (before ICT enablement)
        let snapshot_v0 = Snapshot::builder_for(table_root)
            .at_version(0)
            .build(&engine)?;
        // This snapshot version predates ICT enablement, so ICT is not available
        let result_v0 = snapshot_v0.get_in_commit_timestamp(&engine)?;
        assert_eq!(result_v0, None);

        // Read snapshot at version 2 (after ICT enabled)
        let snapshot_v2 = Snapshot::builder_for(table_root)
            .at_version(2)
            .build(&engine)?;
        // When ICT is enabled and available, timestamp() should return inCommitTimestamp
        let result_v2 = snapshot_v2.get_in_commit_timestamp(&engine)?;
        assert_eq!(result_v2, Some(expected_timestamp));

        Ok(())
    }

    #[tokio::test]
    async fn test_get_timestamp_enablement_version_in_future() -> Result<()> {
        // Test invalid state where snapshot has enablement version in the future - should error
        let table_root = "memory:///test_table/";
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());

        let commit_data = [
            json!({
                "protocol": {
                    "minReaderVersion": TABLE_FEATURES_MIN_READER_VERSION,
                    "minWriterVersion": TABLE_FEATURES_MIN_WRITER_VERSION,
                    "readerFeatures": [],
                    "writerFeatures": ["inCommitTimestamp"]
                }
            }),
            json!({
                "metaData": {
                    "id": "test_id2",
                    "format": {"provider": "parquet", "options": {}},
                    "schemaString": "{\"type\":\"struct\",\"fields\":[]}",
                    "partitionColumns": [],
                    "configuration": {
                        "delta.enableInCommitTimestamps": "true",
                        "delta.inCommitTimestampEnablementVersion": "5", // Enablement after version 1
                        "delta.inCommitTimestampEnablementTimestamp": "1612345678"
                    },
                    "createdTime": 1677811175819u64
                }
            }),
        ];
        commit(table_root, store.as_ref(), 0, commit_data.to_vec()).await;

        // Create commit that predates ICT enablement (no inCommitTimestamp)
        let commit_predates = [create_commit_info(1234567890, None)];
        commit(table_root, store.as_ref(), 1, commit_predates.to_vec()).await;

        let snapshot_predates = Snapshot::builder_for(table_root)
            .at_version(1)
            .build(&engine)?;
        let result_predates = snapshot_predates.get_in_commit_timestamp(&engine);

        // Version 1 with enablement at version 5 is invalid - should error
        assert_result_error_with_message(
            result_predates,
            "Invalid state: snapshot at version 1 has ICT enablement version 5 in the future",
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_get_timestamp_missing_ict_when_enabled() -> Result<()> {
        // Test missing ICT when it should be present - should error
        let table_root = "memory:///test_table/";
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());

        let commit_data = [
            create_protocol(true, Some(TABLE_FEATURES_MIN_READER_VERSION as u32)),
            create_metadata(
                Some("test_id"),
                Some("{\"type\":\"struct\",\"fields\":[]}"),
                Some(1677811175819),
                Some(("0".to_string(), "1612345678".to_string())),
                false,
            ),
        ];
        commit(table_root, store.as_ref(), 0, commit_data.to_vec()).await; // ICT enabled from
        // version 0

        // Create commit without ICT despite being enabled (corrupt case)
        let commit_missing_ict = [create_commit_info(1234567890, None)];
        commit(table_root, store.as_ref(), 1, commit_missing_ict.to_vec()).await;

        let snapshot_missing = Snapshot::builder_for(table_root)
            .at_version(1)
            .build(&engine)?;
        let result = snapshot_missing.get_in_commit_timestamp(&engine);
        assert_result_error_with_message(result, "In-Commit Timestamp not found");

        Ok(())
    }

    #[tokio::test]
    async fn test_get_timestamp_fails_when_commit_missing() -> Result<()> {
        // When ICT is enabled but commit file is not found in log segment,
        // get_in_commit_timestamp should return an error

        let url = Url::parse("memory:///").map_err(KernelError::from)?;
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());

        // Create initial commit with ICT enabled
        let commit_data = [
            create_protocol(true, Some(TABLE_FEATURES_MIN_READER_VERSION as u32)),
            create_metadata(
                Some("test_id"),
                Some("{\"type\":\"struct\",\"fields\":[]}"),
                Some(1677811175819),
                Some(("0".to_string(), "1612345678".to_string())), // ICT enabled from version 0
                false,
            ),
        ];
        commit(url.as_str(), store.as_ref(), 0, commit_data.to_vec()).await;

        // Build snapshot to get table configuration
        let snapshot = Snapshot::builder_for(url.as_str())
            .at_version(0)
            .build(&engine)?;

        let snapshot_no_commit = create_snapshot_with_commit_file_absent_from_log_segment(
            &url,
            snapshot.table_configuration().clone(),
        )?;

        let result = snapshot_no_commit.get_in_commit_timestamp(&engine);
        assert!(matches!(
            assert_kernel_error(&result.unwrap_err()).without_backtrace(),
            KernelError::MissingVersion(0)
        ));

        Ok(())
    }

    #[tokio::test]
    async fn test_get_timestamp_with_checkpoint_and_commit_same_version() -> Result<()> {
        // Test the scenario where both checkpoint and commit exist at the same version with ICT
        // enabled.
        let table_root = "memory:///test_table/";
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());

        // Create 00000000000000000000.json with ICT enabled
        let commit0_data = [
            create_commit_info(1587968586154, None),
            create_protocol(true, Some(TABLE_FEATURES_MIN_READER_VERSION as u32)),
            create_metadata(
                Some("5fba94ed-9794-4965-ba6e-6ee3c0d22af9"),
                Some(
                    "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}",
                ),
                Some(1587968585495),
                Some(("0".to_string(), "1587968586154".to_string())),
                false,
            ),
        ];
        commit(table_root, store.as_ref(), 0, commit0_data.to_vec()).await;

        // Create 00000000000000000001.checkpoint.parquet
        let checkpoint_data = [
            create_commit_info(1587968586154, None),
            create_protocol(true, Some(TABLE_FEATURES_MIN_READER_VERSION as u32)),
            create_metadata(
                Some("5fba94ed-9794-4965-ba6e-6ee3c0d22af9"),
                Some(
                    "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}",
                ),
                Some(1587968585495),
                Some(("0".to_string(), "1587968586154".to_string())),
                false,
            ),
        ];

        let handler = engine.json_handler();
        let json_strings: StringArray = checkpoint_data
            .into_iter()
            .map(|json| json.to_string())
            .collect::<Vec<_>>()
            .into();
        let parsed = handler.parse_json(
            string_array_to_engine_data(json_strings),
            crate::actions::get_commit_schema().clone(),
        )?;
        let checkpoint = ArrowEngineData::try_from_engine_data(parsed)?;
        let checkpoint: RecordBatch = checkpoint.into();

        let mut buffer = vec![];
        let mut writer = ArrowWriter::try_new(&mut buffer, checkpoint.schema(), None)
            .map_err(KernelError::from)?;
        writer.write(&checkpoint).map_err(KernelError::from)?;
        writer.close().map_err(KernelError::from)?;

        let checkpoint_path = delta_path_for_version(1, "checkpoint.parquet");
        store
            .put(&checkpoint_path, buffer.into())
            .await
            .map_err(KernelError::from)?;

        // Create 00000000000000000001.json with ICT
        let expected_ict = 1587968586200i64;
        let commit1_data = [create_commit_info(1587968586200, Some(expected_ict))];
        commit(table_root, store.as_ref(), 1, commit1_data.to_vec()).await;

        // Build snapshot - LogSegment will filter out the commit file because checkpoint exists at
        // same version
        let snapshot = Snapshot::builder_for(table_root)
            .at_version(1)
            .build(&engine)?;

        // We should successfully read ICT by falling back to storage
        let timestamp = snapshot.get_in_commit_timestamp(&engine)?;
        assert_eq!(timestamp, Some(expected_ict));

        Ok(())
    }

    #[rstest]
    #[case::ict_disabled(false)]
    #[case::ict_enabled(true)]
    fn test_get_timestamp_returns_valid_timestamp(#[case] ict_enabled: bool) -> Result<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        let table_path = Url::from_directory_path(temp_dir.path())
            .unwrap()
            .to_string();
        let engine = SyncEngine::new();

        let schema = schema_ref! { nullable "id": INTEGER };

        let mut create_table_builder = create_table(&table_path, schema, "Test/1.0", true);
        if ict_enabled {
            create_table_builder = create_table_builder
                .with_table_properties(vec![(ENABLE_IN_COMMIT_TIMESTAMPS, "true")]);
        }

        let _ = create_table_builder
            .build(&engine)?
            .commit(&engine, &FileSystemCommitter)?;

        let snapshot = Snapshot::builder_for(&table_path).build(&engine)?;
        let ts = snapshot.get_timestamp(&engine)?;
        let now_ms = chrono::Utc::now().timestamp_millis();
        let two_days_ms = 2 * 24 * 60 * 60 * 1000_i64;
        assert!(
            (now_ms - two_days_ms..=now_ms).contains(&ts),
            "timestamp {ts} not within 2 days of now ({now_ms})"
        );

        if ict_enabled {
            let ict_ts = snapshot.get_in_commit_timestamp(&engine)?.unwrap();
            assert_eq!(ts, ict_ts);
        }
        Ok(())
    }

    #[rstest]
    #[case::ict_enabled(true)]
    #[case::ict_disabled(false)]
    #[tokio::test]
    async fn test_get_timestamp_errors_when_commit_file_missing(
        #[case] ict_enabled: bool,
    ) -> Result<()> {
        let url = Url::parse("memory:///").map_err(KernelError::from)?;
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());

        // TODO: refactor `ict_config` from a raw tuple to a dedicated ICTConfig struct so the
        // enablement version and enablement timestamp fields are named and self-documenting.
        // The ict_config tuple is (inCommitTimestampEnablementVersion,
        // inCommitTimestampEnablementTimestamp): if ICT is enabled, the enablement version
        // is 0 with an arbitrary enablement timestamp.
        let ict_config = ict_enabled.then(|| ("0".to_string(), "1612345678".to_string()));
        let reader_version = ict_enabled.then_some(TABLE_FEATURES_MIN_READER_VERSION as u32);

        let mut commit_data = vec![];
        // When ICT is enabled, commitInfo must be the first action (protocol requirement)
        if ict_enabled {
            commit_data.push(create_commit_info(1677811175819, Some(1677811175999)));
        }
        commit_data.extend([
            create_protocol(ict_enabled, reader_version),
            create_metadata(
                Some("test_id"),
                Some("{\"type\":\"struct\",\"fields\":[]}"),
                Some(1677811175819),
                ict_config,
                false,
            ),
        ]);
        commit(url.as_str(), store.as_ref(), 0, commit_data).await;

        let snapshot = Snapshot::builder_for(url.as_str())
            .at_version(0)
            .build(&engine)?;

        let snapshot_no_commit = create_snapshot_with_commit_file_absent_from_log_segment(
            &url,
            snapshot.table_configuration().clone(),
        )?;

        let result = snapshot_no_commit.get_timestamp(&engine);
        assert!(matches!(
            assert_kernel_error(&result.unwrap_err()).without_backtrace(),
            KernelError::MissingVersion(0)
        ));

        Ok(())
    }

    #[rstest]
    #[case::without_checkpoint(None)]
    #[case::with_checkpoint(Some(1))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn snapshot_preserves_missing_commit_source_after_listing(
        #[case] checkpoint_version: Option<Version>,
    ) -> KernelResult<(), Box<dyn StdError>> {
        // GIVEN: a listed snapshot range with or without a checkpoint replay base.
        let table = TestTableBuilder::new()
            .with_log_state(
                LogState::with_latest_version(2).maybe_with_checkpoint_at(checkpoint_version),
            )
            .build()?;
        let engine = SyncEngine::new_with_store(table.store().clone());
        let table_root = Url::parse(table.table_root()).map_err(KernelError::from)?;
        let log_root = table_root.join("_delta_log/").map_err(KernelError::from)?;
        let context = SnapshotLoadMetricContext::for_test();
        let segment = LogSegment::for_snapshot(
            engine.storage_handler().as_ref(),
            log_root.clone(),
            /* log_tail */ vec![],
            /* time_travel_version */ None,
            DEFAULT_CHECKPOINT_SEARCH_BATCH_SIZE,
            context.clone(),
        )?;
        assert_eq!(segment.checkpoint_version, checkpoint_version);
        let missing_commit = segment
            .listed
            .ascending_commit_files
            .last()
            .unwrap()
            .location
            .location
            .clone();

        // WHEN: a commit disappears after listing but before protocol/metadata replay.
        engine.storage_handler().delete(&missing_commit)?;
        let error = Snapshot::try_new_from_log_segment(
            table_root,
            segment,
            &engine,
            context,
            IncrementalReplay::Disabled,
            true, /* built_as_latest */
        )
        .unwrap_err();

        // THEN: checkpoint context is added without losing the original typed read failure.
        let source = if let Some(checkpoint_version) = checkpoint_version {
            let Error::Delta(delta) = &error else {
                panic!("expected a Delta log-file error, got {error:?}");
            };
            assert_eq!(delta.condition(), DeltaErrorCondition::DeltaLogFileNotFound);
            let checkpoint_version = checkpoint_version.to_string();
            assert_eq!(
                delta
                    .parameters()
                    .iter()
                    .map(|p| (p.name(), p.value()))
                    .collect::<Vec<_>>(),
                [
                    ("version", "2"),
                    ("checkpointVersion", checkpoint_version.as_str()),
                    ("logPath", log_root.as_str()),
                ]
            );
            delta.source().unwrap().downcast_ref::<Error>().unwrap()
        } else {
            &error
        };
        assert!(matches!(
            assert_kernel_error(source).without_backtrace(),
            KernelError::FileNotFound(path)
                if path.contains(missing_commit.path().trim_start_matches('/'))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn test_get_timestamp_preserves_commit_read_error() -> Result<()> {
        let table_root = "memory:///";
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());
        let commit_data = vec![
            create_commit_info(1677811175819, Some(1677811175999)),
            create_protocol(true, Some(TABLE_FEATURES_MIN_READER_VERSION as u32)),
            create_metadata(
                Some("test_id"),
                Some("{\"type\":\"struct\",\"fields\":[]}"),
                Some(1677811175819),
                Some(("0".to_string(), "1612345678".to_string())),
                false,
            ),
        ];
        commit(table_root, store.as_ref(), 0, commit_data).await;
        let loaded_snapshot = Snapshot::builder_for(table_root).build(&engine)?;
        // Drop the synthesized CRC so timestamp resolution reads the referenced commit file.
        let snapshot = Snapshot::new_with_crc(
            loaded_snapshot.log_segment().clone(),
            loaded_snapshot.table_configuration().clone(),
            None,
            false,
            false, /* skipped_new_checkpoints */
        )?;
        store
            .delete(&delta_path_for_version(0, "json"))
            .await
            .map_err(KernelError::from)?;

        let result = snapshot.get_timestamp(&engine);
        assert!(
            matches!(
                assert_kernel_error(result.as_ref().unwrap_err()).without_backtrace(),
                KernelError::FileNotFound(_)
            ),
            "expected FileNotFound, got {result:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_get_timestamp_errors_when_ict_missing_from_commit_info() -> Result<()> {
        // ICT is enabled and commit file IS present in the log segment, but the commitInfo
        // action does not carry an inCommitTimestamp value (corrupt/incomplete commit).
        let store = Arc::new(InMemory::new());
        let table_root = "memory:///test_table/";
        let engine = SyncEngine::new_with_store(store.clone());

        let commit0_data = vec![
            create_commit_info(1677811175819, None), // commitInfo without inCommitTimestamp
            create_protocol(true, Some(TABLE_FEATURES_MIN_READER_VERSION as u32)),
            create_metadata(
                Some("test_id"),
                Some("{\"type\":\"struct\",\"fields\":[]}"),
                Some(1677811175819),
                Some(("0".to_string(), "1612345678".to_string())), /* ict enabled at version 0, and an arbitrary timestamp */
                false,
            ),
        ];
        commit(table_root, store.as_ref(), 0, commit0_data).await;

        let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
        let result = snapshot.get_timestamp(&engine);
        assert_result_error_with_message(result, "In-Commit Timestamp not found in commit file");

        Ok(())
    }

    // Verifies the test_context! macro works from kernel/src/ unit tests
    // (crosses the crate type boundary via macro expansion). The kernel can't construct a
    // DefaultEngine here, so we pass a SyncEngine factory.
    #[test]
    fn test_context_macro_works_in_unit_test() {
        let (_engine, snap, _table) = test_utils::test_context!(
            LogState::with_latest_version(2),
            FeatureSet::empty(),
            unpartitioned(),
            checkpoint_json_stats(),
            VersionTarget::Latest,
            SyncEngine::new_with_store
        );
        assert_eq!(snap.version(), 2);
    }

    #[rstest]
    fn test_new_post_commit_simple(#[values(false, true)] with_crc_delta: bool) {
        // GIVEN: A snapshot without a CRC and an optional delta for the next commit.
        let path = std::fs::canonicalize(PathBuf::from("./tests/data/basic_partitioned/")).unwrap();
        let url = url::Url::from_directory_path(path).unwrap();
        let engine = SyncEngine::new();
        let base_snapshot = Snapshot::builder_for(url.clone()).build(&engine).unwrap();
        let next_version = base_snapshot.version() + 1;

        // WHEN: The commit is appended without reading it from storage.
        let fake_new_commit = ParsedLogPath::create_parsed_published_commit(&url, next_version);
        let post_commit_snapshot = base_snapshot
            .new_post_commit(
                fake_new_commit,
                base_snapshot.table_configuration(),
                with_crc_delta.then(CrcDelta::default),
                #[cfg(feature = "adaptive-metadata-in-dev")]
                None,
            )
            .unwrap();

        // THEN: Both paths advance the snapshot without inventing a CRC.
        assert_eq!(post_commit_snapshot.version(), next_version);
        assert_eq!(post_commit_snapshot.log_segment().end_version, next_version);
        assert!(post_commit_snapshot.is_built_as_latest());
        assert!(post_commit_snapshot.base_crc().is_none());
    }

    #[rstest]
    fn test_new_post_commit_advances_crc_only_with_delta_and_current_base(
        #[values(0, 1)] crc_version: Version,
        #[values(false, true)] with_crc_delta: bool,
    ) {
        // GIVEN: A version-one snapshot with a stale or current CRC.
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let url = url::Url::from_directory_path(path).unwrap();
        let engine = SyncEngine::new();

        let built = Snapshot::builder_for(url.clone())
            .at_version(1)
            .build(&engine)
            .unwrap();
        let base_crc = Arc::new(Crc {
            version: crc_version,
            ..Default::default()
        });
        let parent = Snapshot::new_with_crc(
            built.log_segment().clone(),
            built.table_configuration().clone(),
            Some(base_crc.clone()),
            false, /* built_as_latest */
            false, /* skipped_new_checkpoints */
        )
        .unwrap();
        // WHEN: The next commit is appended with or without a CRC delta.
        let commit = ParsedLogPath::create_parsed_published_commit(&url, 2);
        let post = parent
            .new_post_commit(
                commit,
                parent.table_configuration(),
                with_crc_delta.then(CrcDelta::default),
                #[cfg(feature = "adaptive-metadata-in-dev")]
                None,
            )
            .unwrap();

        // THEN: Only a delta on a current CRC can advance it; other cases retain the replay base.
        assert_eq!(post.version(), 2);
        if with_crc_delta && crc_version == 1 {
            assert_eq!(post.crc_at_version().unwrap().version, 2);
        } else {
            assert!(post.crc_at_version().is_none());
            assert!(Arc::ptr_eq(post.base_crc().unwrap(), &base_crc));
        }
        #[cfg(feature = "adaptive-metadata-in-dev")]
        assert_eq!(post.last_manifest_commit.get().is_some(), with_crc_delta);
    }

    #[test]
    fn test_get_protocol_derived_properties() {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let url = url::Url::from_directory_path(path).unwrap();

        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(url).build(&engine).unwrap();

        let props = snapshot.get_protocol_derived_properties();
        assert_eq!(
            props.get("delta.minReaderVersion").unwrap(),
            &TABLE_FEATURES_MIN_READER_VERSION.to_string()
        );
        assert_eq!(
            props.get("delta.minWriterVersion").unwrap(),
            &TABLE_FEATURES_MIN_WRITER_VERSION.to_string()
        );
        assert_eq!(
            props.get("delta.feature.deletionVectors").unwrap(),
            "supported"
        );
    }

    #[tokio::test]
    async fn test_metadata_configuration() {
        let storage = Arc::new(InMemory::new());
        let table_root = "memory:///";
        let engine = SyncEngine::new_with_store(storage.clone());

        // Create a commit with custom configuration
        let actions = vec![
            json!({"commitInfo": {"timestamp": 123, "operation": "CREATE TABLE"}}),
            json!({"protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": [],
                "writerFeatures": []
            }}),
            json!({"metaData": {
                "id": "test-id",
                "format": {"provider": "parquet", "options": {}},
                "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":false,\"metadata\":{}}]}",
                "partitionColumns": [],
                "configuration": {
                    "io.unitycatalog.tableId": "abc-123",
                    "myapp.setting": "value"
                },
                "createdTime": 1234567890
            }}),
        ];
        commit(table_root, &storage, 0, actions).await;

        let snapshot = Snapshot::builder_for(table_root).build(&engine).unwrap();
        let config = snapshot.metadata_configuration();
        assert_eq!(config.get_raw("io.unitycatalog.tableId"), Some("abc-123"));
        assert_eq!(config.get_raw("myapp.setting"), Some("value"));
    }

    /// `physical_differs` records whether column mapping is expected to rename the column: with
    /// mapping on, the domain stores a generated identifier, so only the logical name is
    /// predictable and the physical one must merely differ from it.
    #[rstest::rstest]
    #[case::no_clustering(None, None, None, false)]
    #[case::clustered_no_column_mapping(Some(vec![vec!["region"]]), None, Some(vec!["region"]), false)]
    #[case::clustered_with_column_mapping(
        Some(vec![vec!["region"]]),
        Some("name"),
        Some(vec!["region"]),
        true
    )]
    #[case::nested_no_column_mapping(
        Some(vec![vec!["address", "city"]]),
        None,
        Some(vec!["address", "city"]),
        false
    )]
    #[case::nested_with_column_mapping(
        Some(vec![vec!["address", "city"]]),
        Some("name"),
        Some(vec!["address", "city"]),
        true
    )]
    fn test_get_clustering_column_infos(
        #[case] clustering_cols: Option<Vec<Vec<&str>>>,
        #[case] column_mapping_mode: Option<&str>,
        #[case] expected_logical: Option<Vec<&str>>,
        #[case] physical_differs: bool,
    ) {
        use crate::transaction::create_table::create_table;
        use crate::transaction::data_layout::DataLayout;

        let storage = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(storage);
        let schema = schema_ref! {
            nullable "id": INTEGER,
            nullable "region": STRING,
            nullable "address": {
                nullable "city": STRING,
                nullable "zip": INTEGER,
            },
        };
        let _ = create_table("memory:///", schema, "test", true)
            .fold_with(clustering_cols.as_ref(), |builder, cols| {
                let columns = cols
                    .iter()
                    .map(|path| ColumnName::new(path.iter().copied()))
                    .collect();
                builder.with_data_layout(DataLayout::Clustered { columns })
            })
            .fold_with(column_mapping_mode, |builder, mode| {
                builder.with_table_properties([("delta.columnMapping.mode", mode)])
            })
            .build(&engine)
            .unwrap()
            .commit(&engine, &FileSystemCommitter)
            .unwrap();
        let snapshot = Snapshot::builder_for("memory:///").build(&engine).unwrap();
        let result = snapshot.get_clustering_column_infos(&engine, None).unwrap();

        match expected_logical {
            None => assert_eq!(result, None),
            Some(logical) => {
                let infos = result.expect("clustering infos should be present");
                assert_eq!(infos.len(), 1);
                let info = &infos[0];
                assert_eq!(
                    info.logical_column,
                    ColumnName::new(logical.iter().copied())
                );
                assert_eq!(info.data_type, DataType::STRING);
                assert_eq!(info.physical_column.path().len(), logical.len());
                if physical_differs {
                    assert_ne!(info.physical_column, info.logical_column);
                    for part in info.physical_column.path() {
                        assert!(
                            part.starts_with("col-"),
                            "physical path segment '{part}' should be a column-mapping id"
                        );
                    }
                } else {
                    assert_eq!(info.physical_column, info.logical_column);
                }
            }
        }
    }

    // === estimated_owned_heap_size ===
    /// Test that the estimated_owned_heap_size is correctly considering normal commit jsons,
    /// checkpoint parts, and log compaction files.
    #[test]
    fn estimated_owned_heap_size_on_table_with_many_log_files() {
        // Baseline: 101 commits (v0..=v100), no checkpoint, no compactions.
        let (_engine, baseline_snap, _table) = test_utils::test_context!(
            LogState::with_latest_version(100),
            FeatureSet::empty(),
            unpartitioned(),
            checkpoint_json_stats(),
            VersionTarget::Latest,
            SyncEngine::new_with_store
        );

        let baseline_heap = baseline_snap.estimated_owned_heap_size_bytes();
        let struct_size = size_of::<Snapshot>();
        // Heap size should be at least 5 times the stack size, to account for
        // the 100 commits file metadata.
        assert!(
            baseline_heap > 5 * struct_size,
            "baseline heap {baseline_heap} should exceed 5 * sizeof(Snapshot)={}",
            5 * struct_size
        );

        // 100 extra checkpoint parts: each contributes to heap.
        // Kernel doesn't yet support writing multi-part checkpoints, so we manually add them here.
        let snap_extra_checkpoints =
            snapshot_with_extra_files(&baseline_snap, |listed, log_root| {
                for i in 1..=100u32 {
                    let filename =
                        format!("00000000000000000099.checkpoint.{i:010}.0000000100.parquet");
                    let location = log_root.join(&filename).unwrap();
                    let part = ParsedLogPath::new(crate::FileMeta {
                        location,
                        last_modified: 0,
                        size: 100,
                    })
                    .unwrap();
                    listed.checkpoint_parts.push(part);
                }
            });
        let delta_checkpoints =
            snap_extra_checkpoints.estimated_owned_heap_size_bytes() - baseline_heap;
        assert!(
            delta_checkpoints >= 15_000,
            "delta_checkpoints {delta_checkpoints} should be >= 15_000 for 100 checkpoint parts"
        );

        // 100 extra log compaction files: each contributes to heap.
        // Kernel disables writing log compaction files currently, so we manually add them here.
        let snap_extra_compactions =
            snapshot_with_extra_files(&baseline_snap, |listed, log_root| {
                for i in 0..100u64 {
                    let start = i * 10;
                    let end = start + 5;
                    let filename = format!("{start:020}.{end:020}.compacted.json");
                    let location = log_root.join(&filename).unwrap();
                    let comp = ParsedLogPath::new(crate::FileMeta {
                        location,
                        last_modified: 0,
                        size: 100,
                    })
                    .unwrap();
                    listed.ascending_compaction_files.push(comp);
                }
            });
        let delta_compactions =
            snap_extra_compactions.estimated_owned_heap_size_bytes() - baseline_heap;
        assert!(
            delta_compactions >= 15_000,
            "delta_compactions {delta_compactions} should be >= 15_000 for 100 compaction files"
        );
    }

    /// Two tables that differ only in schema width: the wider schema should bump
    /// estimated_owned_heap_size by approximately the schemaString delta.
    #[test]
    fn estimated_owned_heap_size_reflects_schema_string() {
        fn snap_with_schema(schema: SchemaRef) -> SnapshotRef {
            let store = Arc::new(InMemory::new());
            let engine = SyncEngine::new_with_store(store);
            create_table("memory:///", schema, "test", true)
                .build(&engine)
                .unwrap()
                .commit(&engine, &FileSystemCommitter)
                .unwrap()
                .unwrap_committed();
            Snapshot::builder_for("memory:///").build(&engine).unwrap()
        }

        let small_schema = schema_ref! { nullable "a": INTEGER };
        let wide_schema = Arc::new(
            StructType::try_new(
                (0..50)
                    .map(|i| StructField::nullable(format!("field_{i:03}"), DataType::STRING))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );

        let snap_small = snap_with_schema(small_schema);
        let snap_wide = snap_with_schema(wide_schema);

        let schema_str_delta = snap_wide
            .table_configuration()
            .metadata()
            .schema_string()
            .capacity()
            - snap_small
                .table_configuration()
                .metadata()
                .schema_string()
                .capacity();
        let heap_delta = snap_wide.estimated_owned_heap_size_bytes()
            - snap_small.estimated_owned_heap_size_bytes();
        // Tables differ only in schemaString, so heap_delta should be approximately the
        // schema_str_delta.
        let ratio = heap_delta as f64 / schema_str_delta as f64;
        assert!(
            (0.8..=1.2).contains(&ratio),
            "heap_delta {heap_delta} should be within 20% of schema_str_delta {schema_str_delta} (ratio = {ratio:.3})"
        );
    }

    #[test]
    fn estimated_owned_heap_size_for_version_zero() {
        let table = TestTableBuilder::new().build().unwrap();
        let engine = SyncEngine::new_with_store(table.store().clone());
        let snapshot = Snapshot::builder_for(table.table_root())
            .build(&engine)
            .unwrap();

        let heap = snapshot.estimated_owned_heap_size_bytes();
        assert!(heap > 0, "heap size should be nonzero");
        assert!(
            heap < 10000,
            "heap size {heap} unexpectedly large for v0 snapshot"
        );
    }

    fn snapshot_with_extra_files<F>(baseline: &SnapshotRef, mutate: F) -> Snapshot
    where
        F: FnOnce(&mut LogSegmentFiles, &Url),
    {
        let mut new_log_segment = baseline.log_segment().clone();
        mutate(&mut new_log_segment.listed, &new_log_segment.log_root);
        Snapshot::new(new_log_segment, baseline.table_configuration().clone()).unwrap()
    }

    #[rstest]
    fn log_segment_stats_survives_snapshot_hint_and_incremental_update(
        #[values(None, Some(1), Some(3))] checkpoint: Option<u64>,
        #[values(false, true)] with_crc: bool,
    ) {
        let mut log_state = LogState::with_latest_version(3).maybe_with_checkpoint_at(checkpoint);
        if with_crc {
            log_state = log_state.with_crc_at([3]);
        }
        let table = TestTableBuilder::new()
            .with_log_state(log_state)
            .build()
            .unwrap();
        let engine = SyncEngine::new_with_store(table.store().clone());
        let snapshot = Snapshot::builder_for(table.table_root())
            .build(&engine)
            .unwrap();
        let first_commit = checkpoint.map_or(0, |v| v + 1);
        let expected = LogSegmentStats {
            num_commit_files: 4 - first_commit,
            total_commit_file_bytes: (first_commit..=3)
                .map(|v| {
                    let path = delta_path_for_version(v, "json");
                    futures::executor::block_on(table.store().head(&path))
                        .unwrap()
                        .size
                })
                .sum(),
        };
        assert_eq!(snapshot.log_segment_stats().unwrap(), expected);

        let hinted = Snapshot::builder_for(table.table_root())
            .with_snapshot_hint(snapshot.to_snapshot_hint().unwrap())
            .build(&engine)
            .unwrap();
        assert_eq!(hinted.log_segment_stats().unwrap(), expected);

        let earlier = Snapshot::builder_for(table.table_root())
            .at_version(0)
            .build(&engine)
            .unwrap();
        let updated = Snapshot::builder_from(earlier).build(&engine).unwrap();
        assert_eq!(updated.log_segment_stats().unwrap(), expected);
    }

    // Commits v0..=v12 with a `_last_checkpoint` hint naming v10. Each case searches backward for
    // the v2 checkpoint: one window at the default size, one window per version at size 1.
    //   target_older_than_hint: checkpoints at v2 and v10. The hint is newer than the v5 target,
    //     so the search runs from v5 down to v2: three more listings at size 1.
    //   missing_hinted_checkpoint: a checkpoint only at v2, with the hint overwritten to name v10.
    //     The latest build recovers by searching from v9 down to v2: seven more listings at size 1.
    #[rstest]
    #[case::target_older_than_hint(vec![2, 10], None, Some(5), 5, 3)]
    #[case::missing_hinted_checkpoint(vec![2], Some(10), None, 12, 7)]
    fn checkpoint_search_batch_size_controls_backward_search_listings(
        #[case] checkpoints: Vec<Version>,
        #[case] overwritten_hint_version: Option<Version>,
        #[case] target_version: Option<Version>,
        #[case] expected_version: Version,
        #[case] extra_listings_at_size_one: u64,
    ) {
        // GIVEN commits v0..=v12 with the case's checkpoints and `_last_checkpoint` hint, built
        // with an optional search window and counted storage operations
        let table = TestTableBuilder::new()
            .with_log_state(LogState::with_latest_version(12).with_checkpoint_at(checkpoints))
            .build()
            .unwrap();
        if let Some(version) = overwritten_hint_version {
            let hint = LastCheckpointHint {
                version,
                size: 1,
                ..Default::default()
            };
            let hint_path = Url::parse(table.table_root())
                .unwrap()
                .join("_delta_log/_last_checkpoint")
                .unwrap();
            SyncEngine::new_with_store(table.store().clone())
                .storage_handler()
                .put(&hint_path, hint.to_json_bytes().into(), true)
                .unwrap();
        }
        let build = |batch_size: Option<u64>| {
            let engine =
                CountingEngine::new(Arc::new(SyncEngine::new_with_store(table.store().clone())));
            let mut builder = Snapshot::builder_for(table.table_root());
            if let Some(version) = target_version {
                builder = builder.at_version(version);
            }
            if let Some(batch_size) = batch_size {
                builder =
                    builder.with_checkpoint_search_batch_size(NonZeroU64::new(batch_size).unwrap());
            }
            let snapshot = builder.build(&engine).unwrap();
            (snapshot, engine.storage.op_count())
        };

        // WHEN building with the default window and with a window of 1
        let (default_snapshot, default_storage_ops) = build(None);
        let (small_snapshot, small_storage_ops) = build(Some(1));

        // THEN both use the v2 checkpoint, and the window of 1 costs one listing per extra version
        for snapshot in [&default_snapshot, &small_snapshot] {
            assert_eq!(snapshot.version(), expected_version);
            assert_eq!(snapshot.log_segment().checkpoint_version, Some(2));
        }
        assert_eq!(
            small_storage_ops,
            default_storage_ops + extra_listings_at_size_one
        );
    }
}
