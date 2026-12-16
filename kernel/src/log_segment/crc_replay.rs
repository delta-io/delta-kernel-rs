//! Reverse log replay for incremental CRC construction.
//!
//! Reverse-replays a log segment's commit files to produce a [`CrcDelta`] covering
//! commits `(X, Y]`. Per the incremental equation `Crc[X] + CrcDelta = Crc[Y]`, that
//! delta is applied to a stale base via [`Crc::apply`].
//!
//! The base `Crc[X]` itself can also be built here: [`LogSegment::build_crc_from_checkpoint`]
//! reads a checkpoint into a Complete CRC, and [`LogSegment::build_crc_from_version_zero`] builds
//! one from a full reverse replay when there is neither a CRC nor a checkpoint to root at.
//
// TODO(#2615): support log compaction files.

use std::collections::hash_map::Entry;
use std::sync::{Arc, LazyLock};

use tracing::{instrument, warn};

use super::{CheckpointReadOptions, LogSegment};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::visitors::visit_last_manifest_commit_at;
use crate::actions::visitors::{
    METADATA_LEAVES, PROTOCOL_LEAVES, visit_metadata_at, visit_protocol_at,
};
use crate::actions::{
    ADD_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_FIELD, DomainMetadata, METADATA_FIELD,
    PROTOCOL_FIELD, REMOVE_NAME, SET_TRANSACTION_FIELD, SetTransaction,
};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::{LAST_MANIFEST_COMMIT_FIELD, LastManifestCommit};
use crate::crc::{
    Crc, CrcDelta, FileDeletionVector, FileSizeHistogram, FileStatsDelta, FileStatsPolicy,
    read_crc_file_or_none, size_to_u64,
};
use crate::engine_data::{GetData, TypedGetData as _};
use crate::metrics::{ProtocolMetadataSource, SnapshotLoadMetricContext};
use crate::path::ParsedLogPath;
use crate::schema::{
    ColumnName, ColumnNamesAndTypes, DataType, MetadataColumnSpec, SchemaRef, StructField,
    StructType, column_name, lazy_schema_ref,
};
use crate::snapshot::IncrementalReplay;
use crate::utils::require;
use crate::{Engine, FileMeta, KernelError, KernelResult, RowVisitor, Version};

// Deletion-vector descriptor leaves are required, but are read as nullable so that a malformed
// descriptor makes the deletion-vector totals unknown instead of failing the replay.
static REPLAY_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    // size is required, so its presence marks an Add row.
    nullable ADD_NAME: {
        not_null "size": LONG,
        nullable "deletionVector": { nullable "storageType": STRING, nullable "cardinality": LONG },
    },
    // remove.size is optional, so we read remove.path (required) to know a row is a Remove
    // before reading its size.
    nullable REMOVE_NAME: {
        not_null "path": STRING,
        nullable "size": LONG,
        nullable "extendedFileMetadata": BOOLEAN,
        nullable "deletionVector": { nullable "storageType": STRING, nullable "cardinality": LONG },
    },
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    (&SET_TRANSACTION_FIELD),
    (&DOMAIN_METADATA_FIELD),
    (&REPLAY_COMMIT_INFO_FIELD),
    (StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath)),
};

/// The commitInfo leaves CRC replay reads. `lastManifestCommit` is read only with
/// adaptiveMetadata, so a differently shaped value there cannot fail the read in other builds.
static REPLAY_COMMIT_INFO_FIELD: LazyLock<StructField> = LazyLock::new(|| {
    let fields = [
        StructField::nullable("operation", DataType::STRING),
        StructField::nullable("inCommitTimestamp", DataType::LONG),
    ];
    #[cfg(feature = "adaptive-metadata-in-dev")]
    let fields = fields
        .into_iter()
        .chain([LAST_MANIFEST_COMMIT_FIELD.clone()]);
    StructField::nullable(COMMIT_INFO_NAME, StructType::new_unchecked(fields))
});

impl LogSegment {
    /// Try to build the CRC at this segment's `end_version` from the caller's resolved `base` CRC.
    /// Handles three cases:
    /// - Case 1: no base CRC available -> return None
    /// - Case 2: base CRC at `end_version` -> return it as-is
    /// - Case 3: stale base CRC older than `end_version` -> advance it to `end_version` when
    ///   `incremental_replay` permits, else fall back to normal log replay (return None)
    pub(crate) fn try_build_crc_within_budget(
        &self,
        engine: &dyn Engine,
        base: Option<&Arc<Crc>>,
        incremental_replay: IncrementalReplay,
    ) -> KernelResult<Option<(Arc<Crc>, ProtocolMetadataSource)>> {
        let Some(base) = base else {
            return Ok(None);
        };
        if base.version == self.end_version {
            return Ok(Some((base.clone(), ProtocolMetadataSource::CrcAtTarget)));
        }
        if !(self.has_original_commits(Some(base.version), self.end_version)
            && incremental_replay.should_advance(base.version, self.end_version)?)
        {
            return Ok(None);
        }
        // TODO(#3421): Classify required-commit gaps and replay-file failures during CRC
        // advancement as Delta errors using the base and target versions, preserving the
        // original error sources.
        let advanced = self.build_crc_from_base(engine, base)?;
        Ok(Some((
            Arc::new(advanced),
            ProtocolMetadataSource::CrcAdvancedByReplay,
        )))
    }

    /// Pick the latest CRC to use as an advance base: this segment's on-disk CRC or
    /// `in_memory_base`, whichever is newer, falling back to `in_memory_base` on a failed on-disk
    /// read, except cancellation. Drops a base below the checkpoint; returns None when no candidate
    /// remains.
    pub(crate) fn pick_latest_base_crc(
        &self,
        engine: &dyn Engine,
        in_memory_base: Option<&Arc<Crc>>,
        context: &SnapshotLoadMetricContext,
    ) -> KernelResult<Option<Arc<Crc>>> {
        let preferred_disk_crc = self
            .listed
            .latest_crc_file
            .as_ref()
            .filter(|f| in_memory_base.is_none_or(|m| f.version > m.version));
        let disk_crc = preferred_disk_crc
            .map(|file| read_crc_file_or_none(engine, file, context))
            .transpose()?
            .flatten();
        Ok(disk_crc.or_else(|| in_memory_base.cloned()).filter(|crc| {
            self.checkpoint_version
                .is_none_or(|ckpt| crc.version >= ckpt)
        }))
    }

    /// Read this segment's latest on-disk CRC (`latest_crc_file`), at whatever version it sits.
    /// Returns None when there is no CRC file or a non-cancellation read failure. The CRC may be
    /// stale (older than `end_version`).
    pub(crate) fn read_latest_crc(
        &self,
        engine: &dyn Engine,
        metric_context: &SnapshotLoadMetricContext,
    ) -> KernelResult<Option<Arc<Crc>>> {
        self.pick_latest_base_crc(engine, /* in_memory_base */ None, metric_context)
    }

    /// Produce a fresh `Crc` at `self.end_version` by reverse-replaying the commits in
    /// `(base_crc.version, self.end_version]` and applying the resulting delta to
    /// `base_crc` via [`Crc::apply`].
    #[instrument(
        name = "log_seg.build_crc_from_base",
        skip_all,
        fields(enable_call_frame),
        err
    )]
    pub(crate) fn build_crc_from_base(
        &self,
        engine: &dyn Engine,
        base_crc: &Crc,
    ) -> KernelResult<Crc> {
        let seed_histogram = base_crc
            .file_stats()
            .and_then(|s| s.file_size_histogram())
            .map(|h| {
                FileSizeHistogram::create_empty_with_boundaries(h.sorted_bin_boundaries().to_vec())
            })
            .transpose()?;
        let delta = self.build_crc_delta_from_base(engine, base_crc.version, seed_histogram)?;
        Ok(base_crc.clone().apply(delta, self.end_version))
    }

    /// Build a Complete base [`Crc`] at `checkpoint_version` from this segment's checkpoint files.
    /// The tail commits are folded in separately by the caller as a [`CrcDelta`], so this reads
    /// only the checkpoint. Returns `None` when the segment has no checkpoint, or if protocol or
    /// metadata could not be recovered from it.
    ///
    /// File stats sum the checkpoint's AddFile actions (a reconciled checkpoint holds only live
    /// files). Domain metadata and set transactions are
    /// [`Complete`](DomainMetadataState::Complete) since a checkpoint is authoritative.
    /// `in_commit_timestamp_opt` is left `None`: a checkpoint carries no `commitInfo`, so the
    /// caller sets the ICT on the returned CRC afterward.
    pub(crate) fn build_crc_from_checkpoint(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Option<Crc>> {
        let Some(version) = self.checkpoint_version else {
            return Ok(None);
        };
        // The checkpoint covers the full table, so `into_complete_crc` produces a Complete CRC.
        // Invalid Add sizes mark replay unsafe and degrade its file stats to `Indeterminate`.
        let mut acc = CrcReplayAccumulator::new(Some(FileSizeHistogram::create_default()));
        // Read only the checkpoint parquet plus any V2 sidecars via `create_checkpoint_stream`.
        let batches = self
            .create_checkpoint_stream(
                engine,
                CHECKPOINT_CRC_SCHEMA.clone(),
                CheckpointReadOptions::default(),
            )?
            .actions;
        for batch in batches {
            let batch = batch?;
            let mut visitor = CheckpointCrcVisitor { acc: &mut acc };
            visitor.visit_rows_of(batch.actions())?;
        }
        acc.process_commit_file_end();
        Ok(acc.into_crc_delta().into_complete_crc(version))
    }

    /// Build a Complete [`Crc`] at `end_version` by reverse-replaying every commit in the segment,
    /// for a segment with no CRC and no checkpoint to root at. The commits must run contiguously
    /// from version 0.
    ///
    /// Returns `None` if protocol or metadata could not be recovered. File stats degrade to
    /// [`Indeterminate`](FileStatsState::Indeterminate) if the replay is not incremental-safe.
    pub(crate) fn build_crc_from_version_zero(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Option<Crc>> {
        require!(
            self.checkpoint_version.is_none(),
            KernelError::internal_error(
                "build_crc_from_version_zero called with a checkpoint present"
            )
        );
        self.require_original_commits()?;
        let Some(first) = self.listed.ascending_commit_files.first() else {
            return Ok(None);
        };
        // A log with no checkpoint must start at version 0; a higher first version means a table
        // truncated without a checkpoint.
        require!(first.version == 0, KernelError::MissingVersion(0));
        let delta = self.replay_commits_into_crc_delta(
            engine,
            self.listed.ascending_commit_files.iter(),
            Some(FileSizeHistogram::create_default()),
        )?;
        Ok(delta.into_complete_crc(self.end_version))
    }

    /// Build a `CrcDelta` covering commits `(base_version, self.end_version]` via reverse
    /// log replay. `seed_histogram` is an empty histogram with the same bin boundaries as
    /// the downstream base CRC, or `None` to skip histogram tracking on the delta.
    ///
    /// Errors if `base_version >= self.end_version`. Returns
    /// [`KernelError::OriginalCommitsUnavailable`] if original commits are not retained
    /// throughout the range.
    pub(crate) fn build_crc_delta_from_base(
        &self,
        engine: &dyn Engine,
        base_version: Version,
        seed_histogram: Option<FileSizeHistogram>,
    ) -> KernelResult<CrcDelta> {
        require!(
            base_version < self.end_version,
            KernelError::internal_error(format!(
                "build_crc_delta_from_base: base_version ({}) must be strictly less \
                 than end_version ({})",
                base_version, self.end_version,
            ))
        );

        self.require_original_commits_after(base_version)?;
        let deltas = self
            .listed
            .ascending_commit_files
            .iter()
            .filter(|c| c.version > base_version);
        self.replay_commits_into_crc_delta(engine, deltas, seed_histogram)
    }

    /// Replay the given commits into a [`CrcDelta`]. The shared core of
    /// [`Self::build_crc_delta_from_base`] and [`Self::build_crc_from_version_zero`].
    /// `ascending_commits` are taken oldest-first; `seed_histogram` is an empty histogram with the
    /// downstream base's bin boundaries, or `None` to skip histogram tracking.
    fn replay_commits_into_crc_delta<'a>(
        &self,
        engine: &dyn Engine,
        mut ascending_commits: impl DoubleEndedIterator<Item = &'a ParsedLogPath>,
        seed_histogram: Option<FileSizeHistogram>,
    ) -> KernelResult<CrcDelta> {
        // Replay newest-first: ICT capture reads from the newest commit only.
        let newest = ascending_commits.next_back();
        let locations: Vec<FileMeta> = newest
            .into_iter()
            .chain(ascending_commits.rev())
            .map(|c| c.location.clone())
            .collect();
        let mut acc = CrcReplayAccumulator::new(seed_histogram);
        let batches =
            engine
                .json_handler()
                .read_json_files(&locations, REPLAY_SCHEMA.clone(), None)?;

        for batch_result in batches {
            // Transient visitor borrows the shared accumulator for the duration of the
            // batch; same pattern as `ActionReconciliationVisitor`.
            let mut visitor = CommitCrcVisitor { acc: &mut acc };
            visitor.visit_rows_of(batch_result?.as_ref())?;
        }

        // Run the per-commit invariant on the final (oldest) commit; no successor batch
        // will trigger it.
        acc.process_commit_file_end();

        let delta = acc.into_crc_delta();
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let (Some(newest), Some(last_manifest_commit)) = (newest, &delta.last_manifest_commit) {
            last_manifest_commit.ensure_at_or_before(newest.version)?;
        }
        Ok(delta)
    }
}

// ============================================================================
// Accumulator
// ============================================================================

/// In-progress [`CrcDelta`] plus the scaffolding needed to build it correctly during reverse
/// replay. The visitor calls `process_batch_start` on each batch and the `on_*` methods on
/// each row. After all batches have been folded in and `process_commit_file_end` has run for
/// the final commit, [`Self::into_crc_delta`] returns the result.
struct CrcReplayAccumulator {
    delta: CrcDelta,

    /// True while the visitor is still on the newest commit. Used to gate ICT capture
    /// (only the newest commit contributes to [`CrcDelta::in_commit_timestamp`]). Cannot
    /// be derived from `current_file_url` alone, since after the first batch the URL is
    /// `Some` but we're still on the newest commit until a transition.
    is_first_commit: bool,

    /// URL of the commit file currently being processed. Drives commit-boundary detection:
    /// a different URL on a later batch means we've moved to an older commit.
    current_file_url: Option<String>,

    /// True if the current commit had at least one add/remove row. Combined with
    /// `current_commit_operation` for the per-commit invariant check.
    current_commit_saw_file_action: bool,

    // Aggregate adds and removes separately until commitInfo is known. It may follow file
    // actions, including in a later batch.
    // None marks invalid file statistics for the current commit.
    current_commit_adds: Option<FileStatsDelta>,
    current_commit_removes: Option<FileStatsDelta>,

    /// Operation from the first commitInfo, used to classify file actions at the commit boundary.
    current_commit_operation: Option<String>,
    current_commit_saw_commit_info: bool,
}

impl CrcReplayAccumulator {
    fn new(seed_histogram: Option<FileSizeHistogram>) -> Self {
        Self {
            current_commit_adds: Some(FileStatsDelta::empty(seed_histogram.clone())),
            current_commit_removes: Some(FileStatsDelta::empty(seed_histogram.clone())),
            delta: CrcDelta {
                is_incremental_safe: true,
                file_stats: FileStatsDelta::empty(seed_histogram),
                ..Default::default()
            },
            is_first_commit: true,
            current_file_url: None,
            current_commit_saw_file_action: false,
            current_commit_operation: None,
            current_commit_saw_commit_info: false,
        }
    }

    fn process_batch_start(&mut self, batch_file_url: &str) {
        if self.current_file_url.as_deref() == Some(batch_file_url) {
            return; // same file, still inside the current commit
        }
        if self.current_file_url.is_some() {
            // commit boundary: finalize the previous one, drop "newest" status
            self.process_commit_file_end();
            self.is_first_commit = false;
        }
        self.current_commit_saw_commit_info = false;
        self.current_file_url = Some(batch_file_url.to_owned());
    }

    fn process_commit_file_end(&mut self) {
        // `is_incremental_safe` is one-way; once false, this check has nothing to set.
        if !self.delta.is_incremental_safe {
            return;
        }
        let policy = match self.current_commit_operation.as_deref() {
            _ if !self.current_commit_saw_file_action => FileStatsPolicy::ApplyAll,
            Some(operation) => FileStatsPolicy::for_operation(operation),
            // Checkpoints have reconciled adds and no commitInfo.
            None if self.current_file_url.is_none() => FileStatsPolicy::ApplyAll,
            None => FileStatsPolicy::Unsupported,
        };
        let fs = &mut self.delta.file_stats;
        match (
            policy,
            self.current_commit_adds.as_ref(),
            self.current_commit_removes.as_ref(),
        ) {
            (FileStatsPolicy::ApplyAll, Some(adds), Some(removes)) => {
                fs.accumulate(adds);
                fs.accumulate(removes);
            }
            (FileStatsPolicy::IgnoreAdds, _, Some(removes)) => {
                fs.accumulate(removes);
            }
            (FileStatsPolicy::IgnoreRemoves, Some(adds), _) => {
                fs.accumulate(adds);
            }
            _ => {
                warn!(
                    operation = ?self.current_commit_operation,
                    "CRC reverse-replay: commit at {} has an unsupported operation or invalid \
                     file statistics; defaulting to non-incremental-safe",
                    self.current_file_url.as_deref().unwrap_or("?")
                );
                self.delta.is_incremental_safe = false;
                if policy == FileStatsPolicy::Unsupported {
                    self.delta.unsupported_operation = self.current_commit_operation.take();
                }
            }
        }
        for stats in [
            &mut self.current_commit_adds,
            &mut self.current_commit_removes,
        ] {
            stats
                .get_or_insert_with(|| {
                    FileStatsDelta::empty(self.delta.file_stats.net_histogram.clone())
                })
                .clear();
        }
        self.current_commit_saw_file_action = false;
        self.current_commit_operation = None;
    }

    // ===== Row-level updates (also the seams used by `on_*` unit tests) =====

    /// Called by the visitor once per commitInfo row (gated on any of its fields being present).
    /// `operation` drives per-commit safety classification; `ict` and `last_manifest_commit` are
    /// captured into the delta from the newest commit only, so an absent value there stays `None`.
    /// Duplicate rows are ignored with a warning; the first row supplies all fields.
    fn on_commit_info(
        &mut self,
        operation: Option<&str>,
        ict: Option<i64>,
        #[cfg(feature = "adaptive-metadata-in-dev")] last_manifest_commit: Option<
            LastManifestCommit,
        >,
    ) {
        if self.current_commit_saw_commit_info {
            warn!(
                "CRC reverse-replay: duplicate commitInfo in commit at {}; keeping the first",
                self.current_file_url.as_deref().unwrap_or("?")
            );
            return;
        }
        self.current_commit_operation = operation.map(str::to_owned);
        self.current_commit_saw_commit_info = true;
        if self.is_first_commit {
            self.delta.in_commit_timestamp = ict;
            #[cfg(feature = "adaptive-metadata-in-dev")]
            {
                self.delta.last_manifest_commit = last_manifest_commit;
            }
        }
    }

    fn on_add(&mut self, size: i64) -> KernelResult<()> {
        self.current_commit_saw_file_action = true;
        // Once the delta is no longer incremental-safe, [`Crc::apply`] will transition the
        // file-stats state to `Indeterminate` and discard the accumulated file stats and
        // histogram. Stop accumulating; further math is wasted work.
        if !self.delta.is_incremental_safe {
            return Ok(());
        }
        if size < 0 {
            warn!("CRC reverse-replay: add action has negative size {size}");
            self.current_commit_adds = None;
            return Ok(());
        }
        let Some(fs) = self.current_commit_adds.as_mut() else {
            return Ok(());
        };
        fs.gross_add_files += 1;
        fs.gross_add_bytes += size_to_u64(size)?;
        if let Some(hist) = fs.net_histogram.as_mut() {
            hist.insert(size)?;
        }
        Ok(())
    }

    /// Records the deletion vector of the Add passed to the preceding [`Self::on_add`].
    fn on_add_deletion_vector(&mut self, deletion_vector: FileDeletionVector) {
        if !self.delta.is_incremental_safe {
            return;
        }
        if let Some(fs) = self.current_commit_adds.as_mut() {
            fs.record_deletion_vector(deletion_vector, false);
        }
    }

    /// A missing size makes counted removes unsafe; excluded DV tombstones need no size.
    fn on_remove(&mut self, path: &str, size: Option<i64>) -> KernelResult<()> {
        self.current_commit_saw_file_action = true;
        // Once the delta is no longer incremental-safe, [`Crc::apply`] will transition the
        // file-stats state to `Indeterminate` and discard the accumulated file stats and
        // histogram. Stop accumulating; further math is wasted work.
        if !self.delta.is_incremental_safe {
            return Ok(());
        }
        match size {
            Some(s) if s < 0 => {
                warn!("CRC reverse-replay: remove action at {path} has negative size {s}");
                self.current_commit_removes = None;
            }
            Some(s) => {
                let Some(fs) = self.current_commit_removes.as_mut() else {
                    return Ok(());
                };
                fs.gross_remove_files += 1;
                fs.gross_remove_bytes += size_to_u64(s)?;
                if let Some(hist) = fs.net_histogram.as_mut() {
                    hist.remove(s)?;
                }
            }
            None => {
                warn!("CRC reverse-replay: remove action at {path} has missing size");
                self.current_commit_removes = None;
            }
        }
        Ok(())
    }

    /// Records the deletion vector of the Remove passed to the preceding [`Self::on_remove`].
    fn on_remove_deletion_vector(&mut self, deletion_vector: FileDeletionVector) {
        if !self.delta.is_incremental_safe {
            return;
        }
        if let Some(fs) = self.current_commit_removes.as_mut() {
            fs.record_deletion_vector(deletion_vector, true);
        }
    }

    /// Tombstones (`removed=true`) are kept in the delta; [`Crc::apply`] consumes them as
    /// removals from the base map.
    fn on_domain_metadata(&mut self, domain: String, configuration: String, removed: bool) {
        if let Entry::Vacant(e) = self.delta.domain_metadata.entry(domain.clone()) {
            let dm = if removed {
                DomainMetadata::remove(domain, configuration)
            } else {
                DomainMetadata::new(domain, configuration)
            };
            e.insert(dm);
        }
    }

    fn on_set_transaction(&mut self, app_id: String, version: i64, last_updated: Option<i64>) {
        if let Entry::Vacant(e) = self.delta.set_transactions.entry(app_id.clone()) {
            e.insert(SetTransaction::new(app_id, version, last_updated));
        }
    }

    /// Apply the shared columns (`shared`, laid out by [`shared_columns`] then the protocol and
    /// metadata leaves) from row `i` to the delta. Each visitor reads its source-specific columns
    /// (commit: `_file`/commitInfo/remove) and passes the trailing shared slice here so the shared
    /// leaves live in one place.
    fn apply_shared_columns<'a>(
        &mut self,
        i: usize,
        shared: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        // `add.size` (required) marks an Add row.
        if let Some(size) = shared[SHARED_COL_ADD_SIZE].get_opt(i, "add.size")? {
            self.on_add(size)?;
            let storage_type: Option<&str> = shared[SHARED_COL_ADD_DV_STORAGE_TYPE]
                .get_opt(i, "add.deletionVector.storageType")?;
            let cardinality: Option<i64> = shared[SHARED_COL_ADD_DV_CARDINALITY]
                .get_opt(i, "add.deletionVector.cardinality")?;
            // An Add is a complete file entry, so a missing descriptor means no deletion vector.
            self.on_add_deletion_vector(FileDeletionVector::from_descriptor_leaves(
                storage_type,
                cardinality,
            ));
        }
        if let Some(domain) = shared[SHARED_COL_DM_DOMAIN].get_opt(i, "domainMetadata.domain")? {
            let configuration: String =
                shared[SHARED_COL_DM_CONFIG].get(i, "domainMetadata.configuration")?;
            let removed: bool = shared[SHARED_COL_DM_REMOVED].get(i, "domainMetadata.removed")?;
            self.on_domain_metadata(domain, configuration, removed);
        }
        if let Some(app_id) = shared[SHARED_COL_TXN_APP_ID].get_opt(i, "txn.appId")? {
            let version: i64 = shared[SHARED_COL_TXN_VERSION].get(i, "txn.version")?;
            let last_updated: Option<i64> =
                shared[SHARED_COL_TXN_LAST_UPDATED].get_opt(i, "txn.lastUpdated")?;
            self.on_set_transaction(app_id, version, last_updated);
        }
        let leaves = &shared[N_SHARED_SINGLE_LEAF_COLS..];
        let n_protocol_leaves = PROTOCOL_LEAVES.as_ref().0.len();
        if self.delta.protocol.is_none() {
            self.delta.protocol = visit_protocol_at(i, &leaves[..n_protocol_leaves])?;
        }
        if self.delta.metadata.is_none() {
            self.delta.metadata = visit_metadata_at(i, &leaves[n_protocol_leaves..])?;
        }
        Ok(())
    }

    fn into_crc_delta(self) -> CrcDelta {
        self.delta
    }
}

// ===== Shared column indices =====
// Indices into the shared slice each visitor passes to
// [`CrcReplayAccumulator::apply_shared_columns`], laid out by [`shared_columns`].
// The slice starts at the first shared column.
const SHARED_COL_ADD_SIZE: usize = 0;
const SHARED_COL_DM_DOMAIN: usize = 1;
const SHARED_COL_DM_CONFIG: usize = 2;
const SHARED_COL_DM_REMOVED: usize = 3;
const SHARED_COL_TXN_APP_ID: usize = 4;
const SHARED_COL_TXN_VERSION: usize = 5;
const SHARED_COL_TXN_LAST_UPDATED: usize = 6;
const SHARED_COL_ADD_DV_STORAGE_TYPE: usize = 7;
const SHARED_COL_ADD_DV_CARDINALITY: usize = 8;
/// The single-leaf shared columns end here; the protocol and metadata leaves follow them in the
/// shared slice.
const N_SHARED_SINGLE_LEAF_COLS: usize = SHARED_COL_ADD_DV_CARDINALITY + 1;

/// The columns every source carries (add file, domain metadata, set transaction), in the order
/// [`CrcReplayAccumulator::apply_shared_columns`] assumes. Each visitor appends these to its
/// source-specific columns.
fn shared_columns() -> Vec<(DataType, ColumnName)> {
    vec![
        (DataType::LONG, column_name!("add.size")),
        (DataType::STRING, column_name!("domainMetadata.domain")),
        (
            DataType::STRING,
            column_name!("domainMetadata.configuration"),
        ),
        (DataType::BOOLEAN, column_name!("domainMetadata.removed")),
        (DataType::STRING, column_name!("txn.appId")),
        (DataType::LONG, column_name!("txn.version")),
        (DataType::LONG, column_name!("txn.lastUpdated")),
        (
            DataType::STRING,
            column_name!("add.deletionVector.storageType"),
        ),
        (
            DataType::LONG,
            column_name!("add.deletionVector.cardinality"),
        ),
    ]
}

/// Append the protocol and metadata leaf columns (in that order) to a visitor's fixed columns,
/// shared by both replay visitors' `selected_column_names_and_types`.
fn append_protocol_metadata_leaves(
    fixed: Vec<(DataType, ColumnName)>,
) -> (Vec<ColumnName>, Vec<DataType>) {
    let (mut types, mut names): (Vec<_>, Vec<_>) = fixed.into_iter().unzip();
    for leaves in [&*PROTOCOL_LEAVES, &*METADATA_LEAVES] {
        let (leaf_names, leaf_types) = leaves.as_ref();
        names.extend_from_slice(leaf_names);
        types.extend_from_slice(leaf_types);
    }
    (names, types)
}

/// Validate that `getters` carries exactly the columns a replay visitor projects: `n_fixed`
/// fixed columns plus the protocol and metadata leaves. `visitor_name` names the visitor in the
/// error.
fn check_visitor_getters(
    getters: &[&dyn GetData<'_>],
    n_fixed: usize,
    visitor_name: &str,
) -> KernelResult<()> {
    let n_protocol_leaves = PROTOCOL_LEAVES.as_ref().0.len();
    let n_metadata_leaves = METADATA_LEAVES.as_ref().0.len();
    require!(
        getters.len() == n_fixed + n_protocol_leaves + n_metadata_leaves,
        KernelError::internal_error(format!(
            "Wrong number of {visitor_name} getters: {}",
            getters.len()
        ))
    );
    Ok(())
}

// ============================================================================
// Visitor
// ============================================================================

// ===== Visitor column indices =====
// Indices into the column list returned by [`CommitCrcVisitor::selected_column_names_and_types`].
const COL_FILE: usize = 0;
const COL_OP: usize = 1;
const COL_ICT: usize = 2;
const COL_REMOVE_PATH: usize = 3;
const COL_REMOVE_SIZE: usize = 4;
const COL_REMOVE_EXTENDED_FILE_METADATA: usize = 5;
const COL_REMOVE_DV_STORAGE_TYPE: usize = 6;
const COL_REMOVE_DV_CARDINALITY: usize = 7;
#[cfg(feature = "adaptive-metadata-in-dev")]
const COL_LMC_VERSION: usize = 8;
#[cfg(feature = "adaptive-metadata-in-dev")]
const COL_LMC_CONTENT_ROOT_VERSION: usize = 9;
/// Source-specific columns end here; the shared columns follow.
#[cfg(feature = "adaptive-metadata-in-dev")]
const N_CRC_SPECIFIC_COLS: usize = COL_LMC_CONTENT_ROOT_VERSION + 1;
#[cfg(not(feature = "adaptive-metadata-in-dev"))]
const N_CRC_SPECIFIC_COLS: usize = COL_REMOVE_DV_CARDINALITY + 1;
const N_FIXED_COLS: usize = N_CRC_SPECIFIC_COLS + N_SHARED_SINGLE_LEAF_COLS;

/// Thin shim that pulls leaf values from `getters` and forwards them to the accumulator's
/// `on_*` methods. All behavior lives in [`CrcReplayAccumulator`].
struct CommitCrcVisitor<'a> {
    acc: &'a mut CrcReplayAccumulator,
}

impl RowVisitor for CommitCrcVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            let mut fixed = vec![
                (DataType::STRING, column_name!("_file")),
                (DataType::STRING, column_name!("commitInfo.operation")),
                (DataType::LONG, column_name!("commitInfo.inCommitTimestamp")),
                (DataType::STRING, column_name!("remove.path")),
                (DataType::LONG, column_name!("remove.size")),
                (
                    DataType::BOOLEAN,
                    column_name!("remove.extendedFileMetadata"),
                ),
                (
                    DataType::STRING,
                    column_name!("remove.deletionVector.storageType"),
                ),
                (
                    DataType::LONG,
                    column_name!("remove.deletionVector.cardinality"),
                ),
            ];
            #[cfg(feature = "adaptive-metadata-in-dev")]
            fixed.extend([
                (
                    DataType::LONG,
                    column_name!("commitInfo.lastManifestCommit.version"),
                ),
                (
                    DataType::LONG,
                    column_name!("commitInfo.lastManifestCommit.contentRootVersion"),
                ),
            ]);
            fixed.extend(shared_columns());
            append_protocol_metadata_leaves(fixed).into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        check_visitor_getters(getters, N_FIXED_COLS, "CommitCrcVisitor")?;
        if row_count == 0 {
            return Ok(());
        }
        // `_file` is constant across all rows of a batch per the JsonHandler contract. Read
        // once from row 0 and signal a potential file (commit) transition.
        let file_url: String = getters[COL_FILE].get(0, "_file")?;
        self.acc.process_batch_start(&file_url);

        for i in 0..row_count {
            let operation: Option<String> = getters[COL_OP].get_opt(i, "commitInfo.operation")?;
            let ict: Option<i64> = getters[COL_ICT].get_opt(i, "commitInfo.inCommitTimestamp")?;
            let is_commit_info = operation.is_some() || ict.is_some();
            #[cfg(feature = "adaptive-metadata-in-dev")]
            let last_manifest_commit = visit_last_manifest_commit_at(
                i,
                &getters[COL_LMC_VERSION..=COL_LMC_CONTENT_ROOT_VERSION],
            )?;
            #[cfg(feature = "adaptive-metadata-in-dev")]
            let is_commit_info = is_commit_info || last_manifest_commit.is_some();
            if is_commit_info {
                self.acc.on_commit_info(
                    operation.as_deref(),
                    ict,
                    #[cfg(feature = "adaptive-metadata-in-dev")]
                    last_manifest_commit,
                );
            }

            let remove_path: Option<String> = getters[COL_REMOVE_PATH].get_opt(i, "remove.path")?;
            if let Some(path) = remove_path {
                let remove_size: Option<i64> =
                    getters[COL_REMOVE_SIZE].get_opt(i, "remove.size")?;
                self.acc.on_remove(&path, remove_size)?;
                self.acc
                    .on_remove_deletion_vector(remove_deletion_vector(i, getters)?);
            }

            self.acc
                .apply_shared_columns(i, &getters[N_CRC_SPECIFIC_COLS..])?;
        }
        Ok(())
    }
}

/// Classifies the deletion vector of the Remove in row `i`. Writers may omit file details from a
/// Remove unless it sets `extendedFileMetadata`, so a Remove without a descriptor is known to have
/// no deletion vector only when that flag is true. Delta Spark's `Checksum.scala` uses the same
/// rule for incremental CRCs.
fn remove_deletion_vector<'a>(
    i: usize,
    getters: &[&'a dyn GetData<'a>],
) -> KernelResult<FileDeletionVector> {
    let storage_type: Option<&str> =
        getters[COL_REMOVE_DV_STORAGE_TYPE].get_opt(i, "remove.deletionVector.storageType")?;
    let cardinality: Option<i64> =
        getters[COL_REMOVE_DV_CARDINALITY].get_opt(i, "remove.deletionVector.cardinality")?;
    let extended_file_metadata: Option<bool> =
        getters[COL_REMOVE_EXTENDED_FILE_METADATA].get_opt(i, "remove.extendedFileMetadata")?;
    Ok(
        match FileDeletionVector::from_descriptor_leaves(storage_type, cardinality) {
            FileDeletionVector::Absent if extended_file_metadata != Some(true) => {
                FileDeletionVector::Unknown
            }
            deletion_vector => deletion_vector,
        },
    )
}

// ============================================================================
// Checkpoint base construction
// ============================================================================

/// Action schema for reading a checkpoint into a base [`Crc`], projecting only the leaves the
/// accumulator needs. `add.size` is required, so its presence marks an Add row (a checkpoint Add
/// missing `size` errors at read time). The deletion-vector leaves are read as nullable for the
/// same reason as in [`REPLAY_SCHEMA`]. A checkpoint has no `remove` or `commitInfo` to project.
static CHECKPOINT_CRC_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable ADD_NAME: {
        not_null "size": LONG,
        nullable "deletionVector": { nullable "storageType": STRING, nullable "cardinality": LONG },
    },
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    (&SET_TRANSACTION_FIELD),
    (&DOMAIN_METADATA_FIELD),
};

// A checkpoint has no source-specific columns, so its projection is the shared columns.

/// Pulls leaf values from a checkpoint batch into the shared [`CrcReplayAccumulator`].
struct CheckpointCrcVisitor<'a> {
    acc: &'a mut CrcReplayAccumulator,
}

impl RowVisitor for CheckpointCrcVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| append_protocol_metadata_leaves(shared_columns()).into());
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        check_visitor_getters(getters, N_SHARED_SINGLE_LEAF_COLS, "CheckpointCrcVisitor")?;
        for i in 0..row_count {
            self.acc.apply_shared_columns(i, getters)?;
        }
        Ok(())
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use test_utils::{LoggingTest, add_commit, assert_result_error_with_message};

    use super::*;
    use crate::crc::{
        DeletedRecordCountsHistogram, DeletionVectorStatsDelta, DomainMetadataState, FileStats,
        FileStatsState, SetTransactionState,
    };
    use crate::engine::sync::SyncEngine;
    use crate::object_store::memory::InMemory;
    use crate::table_features::TableFeature;

    impl CrcReplayAccumulator {
        /// [`Self::on_commit_info`] for a commitInfo row without a `lastManifestCommit`.
        fn on_commit_info_without_lmc(&mut self, operation: Option<&str>, ict: Option<i64>) {
            self.on_commit_info(
                operation,
                ict,
                #[cfg(feature = "adaptive-metadata-in-dev")]
                None,
            );
        }
    }

    // ===== Unit tests on `on_*` methods =====

    // ===== commitInfo =====

    #[rstest::rstest]
    #[case::safe(Some("WRITE"), true)]
    #[case::streaming_update(Some("STREAMING UPDATE"), true)]
    #[case::reorg(Some("REORG"), true)]
    #[case::reorg_upgrade_uniform(Some("REORG TABLE UPGRADE UNIFORM"), false)]
    #[case::alter_table(Some("ALTER TABLE"), false)]
    #[case::unsafe_op(Some("ANALYZE STATS"), false)]
    #[case::manual_update(Some("Manual Update"), false)]
    #[case::vacuum_start(Some("VACUUM START"), true)]
    #[case::vacuum_end(Some("VACUUM END"), true)]
    #[case::set_properties(Some("SET TBLPROPERTIES"), false)]
    #[case::unknown(Some("FUTURE OPERATION"), false)]
    #[case::missing_operation(None, false)]
    fn commit_safety_depends_on_operation_only_with_file_actions(
        #[case] op: Option<&str>,
        #[case] is_safe: bool,
        #[values(false, true)] has_file_action: bool,
        #[values(false, true)] commit_info_first: bool,
    ) {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v1.json");
        if commit_info_first {
            acc.on_commit_info_without_lmc(op, None);
        }
        if has_file_action {
            acc.on_add(0).unwrap();
            acc.on_remove("a", Some(0)).unwrap();
        }
        if !commit_info_first {
            acc.on_commit_info_without_lmc(op, None);
        }
        acc.process_commit_file_end();
        assert_eq!(acc.delta.is_incremental_safe, !has_file_action || is_safe);
    }

    #[rstest::rstest]
    #[case::unknown_operation(Some("ANALYZE STATS"), "operation=Some(\"ANALYZE STATS\")")]
    #[case::missing_operation(None, "operation=None")]
    fn unsafe_commit_warning_includes_operation_only_after_file_actions(
        #[case] operation: Option<&str>,
        #[case] expected_operation: &str,
    ) {
        let logging = LoggingTest::new();
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v2.json");
        acc.on_commit_info_without_lmc(Some("VACUUM END"), None);
        acc.process_batch_start("v1.json");
        if let Some(operation) = operation {
            acc.on_commit_info_without_lmc(Some(operation), None);
        }
        assert!(logging.logs().is_empty());

        acc.on_add(0).unwrap();
        assert!(logging.logs().is_empty());
        acc.process_commit_file_end();

        let logs = logging.logs();
        assert!(logs.contains("commit at v1.json"), "{logs}");
        assert!(logs.contains(expected_operation), "{logs}");
        assert!(!logs.contains("VACUUM END"), "{logs}");
    }

    #[test]
    fn on_commit_info_ict_only_preserves_missing_operation() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.on_commit_info_without_lmc(None, Some(1234));
        assert!(acc.current_commit_operation.is_none());
        assert!(acc.delta.is_incremental_safe);
        assert_eq!(acc.delta.in_commit_timestamp, Some(1234));
    }

    #[test]
    fn on_commit_info_captures_ict_only_on_first_commit() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v2.json");
        acc.on_commit_info_without_lmc(Some("WRITE"), Some(2000));
        assert_eq!(acc.delta.in_commit_timestamp, Some(2000));
        acc.process_batch_start("v1.json");
        acc.on_commit_info_without_lmc(Some("WRITE"), Some(1000));
        assert_eq!(acc.delta.in_commit_timestamp, Some(2000));
    }

    #[test]
    fn on_commit_info_first_commit_none_ict_does_not_get_overwritten_by_older() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v2.json");
        acc.on_commit_info_without_lmc(Some("WRITE"), None);
        assert_eq!(acc.delta.in_commit_timestamp, None);
        acc.process_batch_start("v1.json");
        acc.on_commit_info_without_lmc(Some("WRITE"), Some(1000));
        assert_eq!(acc.delta.in_commit_timestamp, None);
    }

    #[rstest::rstest]
    #[case::apply_first("WRITE", "LIQUID TAGGING", 2, 300, true)]
    #[case::ignore_first("LIQUID TAGGING", "WRITE", 1, 200, true)]
    #[case::unsupported_first("UNKNOWN", "WRITE", 0, 0, false)]
    fn duplicate_commit_info_keeps_first_operation_across_batches_and_resets_at_next_commit(
        #[case] first_operation: &str,
        #[case] duplicate_operation: &str,
        #[case] expected_files: i64,
        #[case] expected_bytes: i64,
        #[case] is_safe: bool,
    ) {
        let logging = LoggingTest::new();
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v2.json");
        acc.on_commit_info_without_lmc(Some(first_operation), None);
        acc.on_add(100).unwrap();
        acc.process_batch_start("v2.json");
        acc.on_commit_info_without_lmc(Some(duplicate_operation), None);

        acc.process_batch_start("v1.json");
        acc.on_commit_info_without_lmc(Some("WRITE"), None);
        acc.on_add(200).unwrap();
        acc.process_commit_file_end();
        let delta = acc.into_crc_delta();
        assert_eq!(delta.is_incremental_safe, is_safe);
        assert_eq!(delta.file_stats.net_files(), expected_files);
        assert_eq!(delta.file_stats.net_bytes(), expected_bytes);
        let logs = logging.logs();
        assert_eq!(logs.matches("duplicate commitInfo").count(), 1, "{logs}");
        assert!(logs.contains("commit at v2.json"), "{logs}");
    }

    #[rstest::rstest]
    fn duplicate_commit_info_keeps_first_metadata_in_newest_commit(
        #[values(None, Some(2000))] first_ict: Option<i64>,
        #[values(None, Some(3000))] duplicate_ict: Option<i64>,
    ) {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v2.json");
        #[cfg(feature = "adaptive-metadata-in-dev")]
        let first_manifest_commit = first_ict.map(|_| LastManifestCommit::new(1, 1).unwrap());
        acc.on_commit_info(
            Some("WRITE"),
            first_ict,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            first_manifest_commit.clone(),
        );
        #[cfg(feature = "adaptive-metadata-in-dev")]
        let duplicate_manifest_commit =
            duplicate_ict.map(|_| LastManifestCommit::new(2, 2).unwrap());
        acc.process_batch_start("v2.json");
        acc.on_commit_info(
            Some("WRITE"),
            duplicate_ict,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            duplicate_manifest_commit,
        );
        acc.process_batch_start("v1.json");
        acc.on_commit_info(
            Some("WRITE"),
            Some(1000),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            Some(LastManifestCommit::new(1, 1).unwrap()),
        );
        acc.process_commit_file_end();
        let delta = acc.into_crc_delta();
        assert_eq!(delta.in_commit_timestamp, first_ict);
        #[cfg(feature = "adaptive-metadata-in-dev")]
        assert_eq!(delta.last_manifest_commit, first_manifest_commit);
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn on_commit_info_captures_last_manifest_commit_only_on_first_commit() {
        let lmc = |v| Some(LastManifestCommit::new(v, v).unwrap());
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v3.json");
        acc.on_commit_info(Some("WRITE"), None, lmc(3));
        acc.process_batch_start("v2.json");
        acc.on_commit_info(Some("WRITE"), None, lmc(1));
        assert_eq!(acc.delta.last_manifest_commit, lmc(3));
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn on_commit_info_absent_last_manifest_commit_on_newest_commit_is_not_backfilled_by_older() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v3.json");
        acc.on_commit_info_without_lmc(Some("WRITE"), None);
        acc.process_batch_start("v2.json");
        acc.on_commit_info(None, None, Some(LastManifestCommit::new(1, 1).unwrap()));
        assert_eq!(acc.delta.last_manifest_commit, None);
    }

    // ===== add =====

    #[test]
    fn on_add_increments_files_and_bytes() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.on_add(100).unwrap();
        acc.on_add(200).unwrap();
        acc.process_commit_file_end();
        assert_eq!(acc.delta.file_stats.net_files(), 2);
        assert_eq!(acc.delta.file_stats.net_bytes(), 300);
        assert!(acc.delta.is_incremental_safe);
    }

    #[test]
    fn on_add_negative_size_trips_is_incremental_safe() {
        let mut acc = CrcReplayAccumulator::new(Some(FileSizeHistogram::create_default()));
        acc.on_add(-1).unwrap();
        assert!(acc.current_commit_saw_file_action);
        acc.process_commit_file_end();
        assert!(!acc.delta.is_incremental_safe);
    }

    // ===== remove =====

    #[test]
    fn on_remove_with_size_decrements_files_and_bytes() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.on_remove("p", Some(50)).unwrap();
        acc.process_commit_file_end();
        assert_eq!(acc.delta.file_stats.net_files(), -1);
        assert_eq!(acc.delta.file_stats.net_bytes(), -50);
        assert!(acc.delta.is_incremental_safe);
    }

    #[rstest::rstest]
    fn on_remove_missing_size_trips_is_incremental_safe(#[values("WRITE", "REORG")] op: &str) {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.on_commit_info_without_lmc(Some(op), None);
        assert!(acc.delta.is_incremental_safe);
        acc.on_remove("p", None).unwrap();
        assert!(acc.current_commit_saw_file_action);
        acc.process_commit_file_end();
        assert!(!acc.delta.is_incremental_safe);
    }

    #[test]
    fn on_remove_negative_size_trips_is_incremental_safe() {
        let mut acc = CrcReplayAccumulator::new(Some(FileSizeHistogram::create_default()));
        acc.on_remove("p", Some(-1)).unwrap();
        assert!(acc.current_commit_saw_file_action);
        acc.process_commit_file_end();
        assert!(!acc.delta.is_incremental_safe);
    }

    // ===== domainMetadata =====

    #[test]
    fn on_domain_metadata_first_seen_in_reverse_wins() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.on_domain_metadata("d".into(), "new".into(), false);
        acc.on_domain_metadata("d".into(), "old".into(), false);
        assert_eq!(acc.delta.domain_metadata["d"].configuration(), "new");
        assert!(!acc.delta.domain_metadata["d"].is_removed());
    }

    #[test]
    fn on_domain_metadata_tombstone_is_kept() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.on_domain_metadata("d".into(), "v".into(), true);
        assert!(acc.delta.domain_metadata["d"].is_removed());
    }

    // ===== txn =====

    #[test]
    fn on_set_transaction_first_seen_in_reverse_wins() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.on_set_transaction("a".into(), 99, Some(123));
        acc.on_set_transaction("a".into(), 1, Some(0));
        assert_eq!(acc.delta.set_transactions["a"].version, 99);
    }

    // ===== auxiliary =====

    #[test]
    fn accumulator_with_seed_histogram_inserts_into_seeded_bin() {
        let seed = FileSizeHistogram::create_empty_with_boundaries(vec![0, 200, 1000]).unwrap();
        let mut acc = CrcReplayAccumulator::new(Some(seed));
        acc.on_add(150).unwrap();
        acc.process_commit_file_end();
        let hist = acc.delta.file_stats.net_histogram.as_ref().unwrap();
        assert_eq!(hist.sorted_bin_boundaries(), &[0, 200, 1000]);
        assert_eq!(hist.file_counts()[0], 1);
        assert_eq!(hist.total_bytes()[0], 150);
    }

    #[test]
    fn accumulator_with_no_seed_histogram_keeps_delta_histogram_none() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.on_add(150).unwrap();
        assert!(acc.delta.file_stats.net_histogram.is_none());
    }

    #[test]
    fn into_crc_delta_transfers_accumulated_state() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.on_add(42).unwrap();
        acc.process_commit_file_end();
        let delta = acc.into_crc_delta();
        assert_eq!(delta.file_stats.net_files(), 1);
        assert_eq!(delta.file_stats.net_bytes(), 42);
    }

    #[test]
    fn visitor_schema_length_matches_column_indices() {
        let mut acc = CrcReplayAccumulator::new(None);
        let visitor = CommitCrcVisitor { acc: &mut acc };
        let (names, types) = visitor.selected_column_names_and_types();
        let expected =
            N_FIXED_COLS + PROTOCOL_LEAVES.as_ref().0.len() + METADATA_LEAVES.as_ref().0.len();
        assert_eq!(names.len(), expected);
        assert_eq!(types.len(), expected);
    }

    #[test]
    fn checkpoint_visitor_schema_length_matches_column_indices() {
        let mut acc = CrcReplayAccumulator::new(None);
        let visitor = CheckpointCrcVisitor { acc: &mut acc };
        let (names, types) = visitor.selected_column_names_and_types();
        let expected = N_SHARED_SINGLE_LEAF_COLS
            + PROTOCOL_LEAVES.as_ref().0.len()
            + METADATA_LEAVES.as_ref().0.len();
        assert_eq!(names.len(), expected);
        assert_eq!(types.len(), expected);
    }

    // ===== Commit-boundary state machine: direct accumulator tests =====
    //
    // `SyncEngine` emits one batch per file, so multi-batch-per-file scenarios are only
    // reachable by driving the accumulator directly.

    #[rstest::rstest]
    #[case::ignore_adds("LIQUID TAGGING", &[1000])]
    #[case::ignore_removes("Deletion Vector Tombstones", &[100, 200, 1000])]
    fn operation_exclusions_apply_only_to_the_current_commit_and_action_type(
        #[case] operation: &str,
        #[case] expected_sizes: &[i64],
        #[values(false, true)] commit_info_first: bool,
        #[values(false, true)] invalid_ignored_action: bool,
    ) {
        let mut expected_histogram =
            FileSizeHistogram::create_empty_with_boundaries(vec![0, 150, 1000]).unwrap();
        let mut acc = CrcReplayAccumulator::new(Some(expected_histogram.clone()));
        acc.process_batch_start("v3.json");
        acc.on_commit_info_without_lmc(Some("RECOMPRESSION"), None);
        acc.on_add(1000).unwrap();

        acc.process_batch_start("v2.json");
        if commit_info_first {
            acc.on_commit_info_without_lmc(Some(operation), None);
        }
        if invalid_ignored_action {
            if operation == "LIQUID TAGGING" {
                acc.on_add(-1).unwrap();
            } else {
                acc.on_remove("a", None).unwrap();
            }
        }
        acc.on_add(200).unwrap();
        acc.process_batch_start("v2.json");
        acc.on_remove("a", Some(100)).unwrap();
        if !commit_info_first {
            acc.on_commit_info_without_lmc(Some(operation), None);
        }

        acc.process_batch_start("v1.json");
        acc.on_add(100).unwrap();
        acc.on_commit_info_without_lmc(Some("WRITE"), None);
        acc.process_commit_file_end();
        let delta = acc.into_crc_delta();
        assert!(delta.is_incremental_safe);
        assert_eq!(delta.file_stats.net_files(), expected_sizes.len() as i64);
        assert_eq!(
            delta.file_stats.net_bytes(),
            expected_sizes.iter().sum::<i64>()
        );
        for &size in expected_sizes {
            expected_histogram.insert(size).unwrap();
        }
        assert_eq!(delta.file_stats.net_histogram, Some(expected_histogram));
    }

    #[rstest::rstest]
    #[case::negative_ignored_add("LIQUID TAGGING", true, Some(-1))]
    #[case::missing_ignored_remove("Deletion Vector Tombstones", false, None)]
    #[case::negative_ignored_remove("Deletion Vector Tombstones", false, Some(-1))]
    fn ignored_actions_do_not_require_valid_file_sizes(
        #[case] operation: &str,
        #[case] is_add: bool,
        #[case] size: Option<i64>,
    ) {
        let mut acc = CrcReplayAccumulator::new(Some(FileSizeHistogram::create_default()));
        acc.process_batch_start("v1.json");
        if is_add {
            acc.on_add(size.unwrap()).unwrap();
        } else {
            acc.on_remove("a", size).unwrap();
        }
        acc.on_commit_info_without_lmc(Some(operation), None);
        acc.process_commit_file_end();
        let delta = acc.into_crc_delta();
        assert!(delta.is_incremental_safe);
        assert_eq!(delta.file_stats.net_files(), 0);
        assert_eq!(delta.file_stats.net_bytes(), 0);
        assert_eq!(
            delta.file_stats.net_histogram,
            Some(FileSizeHistogram::create_default())
        );
    }

    #[rstest::rstest]
    #[case::ignore_adds("LIQUID TAGGING", true, (0, -15, -1))]
    #[case::ignore_removes("Deletion Vector Tombstones", false, (2, 25, 1))]
    fn operation_exclusions_apply_to_deletion_vector_stats(
        #[case] operation: &str,
        #[case] ignores_adds: bool,
        #[case] (net_deletion_vectors, net_deleted_records, net_bin_2): (i64, i64, i64),
    ) {
        // GIVEN: v2 has an ignored action whose deletion vector would change the stats (a re-add
        // with a 50-row DV, or a tombstone remove with an unknown DV) and a counted action of the
        // other type with a 20-row DV. v1 adds a file with a 5-row DV.
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v2.json");
        acc.on_commit_info_without_lmc(Some(operation), None);
        let (add_dv, remove_dv) = if ignores_adds {
            (
                FileDeletionVector::Present { cardinality: 50 },
                FileDeletionVector::Present { cardinality: 20 },
            )
        } else {
            (
                FileDeletionVector::Present { cardinality: 20 },
                FileDeletionVector::Unknown,
            )
        };
        acc.on_add(100).unwrap();
        acc.on_add_deletion_vector(add_dv);
        acc.on_remove("a", Some(100)).unwrap();
        acc.on_remove_deletion_vector(remove_dv);
        acc.process_batch_start("v1.json");
        acc.on_commit_info_without_lmc(Some("WRITE"), None);
        acc.on_add(100).unwrap();
        acc.on_add_deletion_vector(FileDeletionVector::Present { cardinality: 5 });

        // WHEN: replay finishes
        acc.process_commit_file_end();
        let delta = acc.into_crc_delta();

        // THEN: only v1's add and v2's counted action contribute. v1's DV lands in bin 1
        // (1-9 rows) and v2's counted 20-row DV in bin 2 (10-99 rows).
        assert!(delta.is_incremental_safe);
        let mut net_histogram = [0; DeletedRecordCountsHistogram::BIN_BOUNDARIES.len()];
        net_histogram[1] = 1;
        net_histogram[2] = net_bin_2;
        assert_eq!(
            delta.file_stats.deletion_vector_stats,
            Some(DeletionVectorStatsDelta {
                net_deletion_vectors,
                net_deleted_records,
                net_histogram,
            })
        );
    }

    #[rstest::rstest]
    #[case::ignore_adds("LIQUID TAGGING", 100, None)]
    #[case::ignore_removes("Deletion Vector Tombstones", -1, Some(100))]
    fn invalid_counted_actions_are_not_masked_by_valid_ignored_actions(
        #[case] operation: &str,
        #[case] add_size: i64,
        #[case] remove_size: Option<i64>,
    ) {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v1.json");
        acc.on_add(add_size).unwrap();
        acc.on_remove("a", remove_size).unwrap();
        acc.on_commit_info_without_lmc(Some(operation), None);
        acc.process_commit_file_end();
        let delta = acc.into_crc_delta();
        assert!(!delta.is_incremental_safe);
        assert!(delta.unsupported_operation.is_none());
    }

    #[test]
    fn per_commit_invariant_holds_when_file_action_and_commit_info_split_across_batches_of_one_file()
     {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v1.json");
        acc.on_add(0).unwrap();
        acc.process_batch_start("v1.json");
        acc.on_commit_info_without_lmc(Some("WRITE"), None);
        acc.process_commit_file_end();
        assert!(acc.delta.is_incremental_safe);
    }

    #[test]
    fn per_commit_invariant_trips_when_file_action_has_no_safe_op_across_batches() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v1.json");
        acc.on_add(0).unwrap();
        acc.process_batch_start("v1.json");
        acc.process_commit_file_end();
        assert!(!acc.delta.is_incremental_safe);
    }

    #[test]
    fn per_commit_invariant_trips_when_file_action_has_commit_info_but_no_operation() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v1.json");
        acc.on_add(100).unwrap();
        acc.on_commit_info_without_lmc(None, Some(42));
        acc.process_commit_file_end();
        assert!(!acc.delta.is_incremental_safe);
    }

    #[test]
    fn is_first_commit_stays_true_across_batches_of_same_file() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v2.json");
        acc.process_batch_start("v2.json");
        acc.process_batch_start("v2.json");
        assert!(acc.is_first_commit);
    }

    #[test]
    fn is_first_commit_becomes_false_after_file_transition() {
        let mut acc = CrcReplayAccumulator::new(None);
        acc.process_batch_start("v2.json");
        acc.process_batch_start("v1.json");
        assert!(!acc.is_first_commit);
    }

    // ===== End-to-end smoke =====
    //
    // Tests all aspects of the full pipeline via the visitor.

    #[tokio::test]
    async fn end_to_end_smoke_full_coverage() {
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());
        let root = "memory:///t/";

        // v0: bootstrap. Protocol already supports `domainMetadata` and `inCommitTimestamp`
        // so the v1 DM action and v2 commitInfo with ICT are well-formed. v0 is outside
        // the replay range; the segment covers (0, 2].
        add_commit(root, store.as_ref(), 0, r#"
{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"writerFeatures":["domainMetadata","inCommitTimestamp"]}}
{"metaData":{"id":"id-0","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{},"createdTime":0}}
"#.to_string()).await.unwrap();

        // v1: DM add, txn add, four file adds spanning histogram bins 0 (sizes 100, 200),
        // 1 (size 10000), and 2 (size 20000).
        add_commit(
            root,
            store.as_ref(),
            1,
            r#"
{"add":{"path":"a","partitionValues":{},"size":100,"modificationTime":1,"dataChange":true}}
{"add":{"path":"b","partitionValues":{},"size":200,"modificationTime":1,"dataChange":true}}
{"add":{"path":"c","partitionValues":{},"size":10000,"modificationTime":1,"dataChange":true}}
{"add":{"path":"d","partitionValues":{},"size":20000,"modificationTime":1,"dataChange":true}}
{"domainMetadata":{"domain":"keep","configuration":"cfg","removed":false}}
{"txn":{"appId":"app1","version":1,"lastUpdated":1}}
{"commitInfo":{"timestamp":1,"operation":"WRITE"}}
"#
            .to_string(),
        )
        .await
        .unwrap();

        // v2 (newest): protocol upgrade that adds `rowTracking` on top of v0's features,
        // new metadata, DM tombstone, second txn, one remove (bin 0), commitInfo with ICT.
        add_commit(root, store.as_ref(), 2, r#"
{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"writerFeatures":["domainMetadata","inCommitTimestamp","rowTracking"]}}
{"metaData":{"id":"id-2","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{"delta.enableRowTracking":"true"},"createdTime":2}}
{"remove":{"path":"a","deletionTimestamp":2,"dataChange":true,"size":100}}
{"domainMetadata":{"domain":"drop","configuration":"","removed":true}}
{"txn":{"appId":"app2","version":5,"lastUpdated":2}}
{"commitInfo":{"timestamp":2,"operation":"WRITE","inCommitTimestamp":9999}}
"#.to_string()).await.unwrap();

        let log_root = url::Url::parse(root).unwrap().join("_delta_log/").unwrap();
        let segment = LogSegment::for_snapshot_impl(
            engine.storage_handler().as_ref(),
            log_root,
            vec![],
            None,
            Some(2),
        )
        .unwrap();

        // A seed histogram is required for the replay to track histogram bin updates.
        let base = Crc {
            file_stats_state: FileStatsState::Complete(FileStats {
                num_files: 0,
                table_size_bytes: 0,
                file_size_histogram: Some(FileSizeHistogram::create_default()),
            }),
            domain_metadata_state: DomainMetadataState::Complete(HashMap::new()),
            set_transaction_state: SetTransactionState::Complete(HashMap::new()),
            ..Default::default()
        };
        let crc = segment.build_crc_from_base(&engine, &base).unwrap();

        // Newest-wins: v2's upgraded protocol (now carries `rowTracking` on top of v0's
        // features), v2's metadata, v2's ICT.
        assert_eq!(crc.version, 2);
        assert_eq!(crc.protocol.min_writer_version(), 7);
        assert!(crc.protocol.has_table_feature(&TableFeature::RowTracking));
        assert!(
            crc.protocol
                .has_table_feature(&TableFeature::InCommitTimestamp)
        );
        assert!(
            crc.protocol
                .has_table_feature(&TableFeature::DomainMetadata)
        );
        assert_eq!(crc.metadata.id(), "id-2");
        assert_eq!(crc.in_commit_timestamp_opt, Some(9999));

        // DM: "keep" inserted from v1; "drop" tombstone applied (no-op on empty base).
        let dm = crc.domain_metadata_state.expect_complete();
        assert_eq!(dm.get("keep").unwrap().configuration(), "cfg");
        assert!(!dm.contains_key("drop"));

        // Both txns upserted across the two commits.
        let txn = crc.set_transaction_state.expect_complete();
        assert_eq!(txn.get("app1").unwrap().version, 1);
        assert_eq!(txn.get("app2").unwrap().version, 5);

        // 4 adds spanning bins 0/1/2 minus 1 remove in bin 0:
        //   bin 0: +2 files (100 + 200 = 300 bytes) - 1 file (100 bytes) = 1 file, 200 bytes
        //   bin 1: +1 file (10000 bytes)
        //   bin 2: +1 file (20000 bytes)
        // Totals: 3 files, 30200 bytes.
        let stats = crc.file_stats().unwrap();
        assert_eq!(stats.num_files(), 3);
        assert_eq!(stats.table_size_bytes(), 30_200);
        let hist = stats.file_size_histogram().unwrap();
        assert_eq!(hist.file_counts()[0], 1);
        assert_eq!(hist.total_bytes()[0], 200);
        assert_eq!(hist.file_counts()[1], 1);
        assert_eq!(hist.total_bytes()[1], 10_000);
        assert_eq!(hist.file_counts()[2], 1);
        assert_eq!(hist.total_bytes()[2], 20_000);
    }

    #[tokio::test]
    async fn build_crc_delta_from_base_errors_when_base_version_geq_end_version() {
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());
        let root = "memory:///t/";
        add_commit(
            root,
            store.as_ref(),
            0,
            r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":1}}"#.to_string(),
        )
        .await
        .unwrap();
        let log_root = url::Url::parse(root).unwrap().join("_delta_log/").unwrap();
        let segment = LogSegment::for_snapshot_impl(
            engine.storage_handler().as_ref(),
            log_root,
            vec![],
            None,
            Some(0),
        )
        .unwrap();
        for base in [0, 5] {
            assert_result_error_with_message(
                segment.build_crc_delta_from_base(&engine, base, None),
                "must be strictly less than end_version",
            );
        }
    }

    #[tokio::test]
    async fn build_crc_from_version_zero_no_checkpoint_first_commit_nonzero_errors() {
        let store = Arc::new(InMemory::new());
        let engine = SyncEngine::new_with_store(store.clone());
        let root = "memory:///t/";
        add_commit(
            root,
            store.as_ref(),
            1,
            r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":1}}"#.to_string(),
        )
        .await
        .unwrap();
        let log_root = url::Url::parse(root).unwrap().join("_delta_log/").unwrap();
        let segment = LogSegment::for_snapshot_impl(
            engine.storage_handler().as_ref(),
            log_root,
            vec![],
            None,
            Some(1),
        )
        .unwrap();
        assert!(matches!(
            segment.build_crc_from_version_zero(&engine),
            Err(KernelError::MissingVersion(0))
        ));
    }
}
