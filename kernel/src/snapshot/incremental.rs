//! Incremental [`Snapshot`] update.
//!
//! Public API: `Snapshot::builder_from(existing).build(engine)`. The case-by-case
//! behavior lives in [`Snapshot::try_new_from`].

use std::sync::Arc;

use tracing::{debug, error, instrument};

use super::{IncrementalReplay, PreparedSnapshot, Snapshot};
use crate::log_segment::{LogSegment, PmResolution};
use crate::log_segment_files::{CheckpointHandling, LogSegmentFiles};
use crate::metrics::{
    SnapshotLoadMetricContext, emit_log_segment_load, emit_log_segment_load_failure,
    emit_protocol_metadata_load, emit_protocol_metadata_load_failure,
};
use crate::path::ParsedLogPath;
use crate::table_configuration::TableConfiguration;
use crate::{Engine, KernelError, Result, Version};

/// The assembled outcome of the listing phase of an incremental update. Listing/assembly
/// failures surface as `Err` from [`Snapshot::build_new_segment`], not a variant here.
///
/// See [`Snapshot::try_new_from`] for the case taxonomy these outcomes map onto.
enum NewSegment {
    /// No new segment to build. The caller reuses the snapshot with updated build flags.
    Unchanged,
    /// A checkpoint ahead of the existing snapshot requires a full rebuild from it.
    Rebuild(LogSegment),
    /// New commits merged into the existing segment; ready for incremental P&M.
    Combined(LogSegment),
}

impl Snapshot {
    // ============================================================================
    // Public entry
    // ============================================================================

    /// Incrementally update an existing [`Snapshot`] to a more recent version. Variables used
    /// below:
    ///
    /// - `T` = effective target version: the time-travel version from
    ///   [`SnapshotBuilder::at_version`] when set, otherwise the `max_catalog_version` from
    ///   [`SnapshotBuilder::with_max_catalog_version`] when supplied, otherwise unset (defaults to
    ///   latest).
    /// - `S1` = existing snapshot version.
    /// - `S2` = new snapshot version (= end version of the new listing). When `T` is set, the
    ///   listing is upper-bounded by `T`, so `S2 == T`.
    /// - `C1` = existing checkpoint version (if any).
    /// - `C2` = new checkpoint version (if found in the listing). Always `<= S2`, since `C2` is by
    ///   definition a checkpoint observed within the listing. By transitivity, `C2 <= T` when `T`
    ///   is set.
    ///
    /// The log listing is catalog-log-tail aware: any `log_tail` provided to the builder is
    /// merged with filesystem listings.
    /// [`SnapshotBuilder::build`] validates catalog inputs before this update and requires a
    /// catalog bound when a latest version request returns a catalog-managed snapshot, including
    /// cached reuse.
    ///
    /// Position layout per case (`....` is the version axis; `====` marks the range read for
    /// P+M replay; `listed` is the listing range; `read` is what's read for P+M):
    ///
    /// ```text
    ///             positions                       listed       read       outcome
    /// Case A:     C1 ........ S1 (= T)            -            -          return existing
    /// Case B:     C1 .. T .. S1                   -            -          error (T < S1)
    /// Case C.1:   C1 .. S1 .. T                   empty        -          error (T unreachable)
    /// Case C.2:   C1 .. S1                        empty        -          return existing
    /// Case D.1:   C1 .. S1 .. C2 ===== S2         [C1+1, S2]   [C2, S2]   rebuild from C2
    /// Case D.2:   C1 . C2 .. S1 ====== S2         [C1+1, S2]   (S1, S2]   advance base, -> F
    /// Case E:     C1 .. S1 (= S2)                 [C1+1, S1]   -          return existing
    /// Case F:     C1 .. S1 ====== S2              [C1+1, S2]   (S1, S2]   incremental update
    /// ```
    ///
    /// In the incremental cases (D.2, F), the existing snapshot's P+M at `S1` is the baseline, and
    /// only commits in `(S1, S2]` are replayed for newer P+M on top of it. A base CRC newer than
    /// `S1`, when present, serves as the baseline instead.
    ///
    /// - **A.** `T == S1`: reuse the existing snapshot, clearing its latest claim if the catalog
    ///   bound is newer than `S1`.
    /// - **B.** `T < S1`: error. The incremental path only moves forward.
    /// - Otherwise (`T` unset or `T > S1`), list the log from `C1+1` (or from version 1 if there is
    ///   no existing checkpoint), and one of the following applies:
    ///   - **C.** Listing is empty:
    ///     - **C.1.** `T` is set: error (target is newer than anything in the log).
    ///     - **C.2.** `T` is unset: return the existing snapshot.
    ///   - **D.** Listing contains a checkpoint:
    ///     - **D.1.** `C2 > S1`: the new checkpoint at `C2` already captures the table state
    ///       through version `C2`, including changes in `(S1, C2]`, so we can use it as the new
    ///       base instead of replaying those commits. Build a fresh snapshot from `C2`.
    ///     - **D.2.** `C2 <= S1`: the existing snapshot's P+M (at `S1`) already reflects everything
    ///       `C2` would tell us, so we skip reading `C2` for P+M. Fall through to case F to replay
    ///       only commits `> S1` for P+M; the combined segment uses `C2` as its checkpoint base,
    ///       producing a better log segment with fewer deltas above the checkpoint (e.g. faster
    ///       distributed log replay).
    ///   - **E.** Listing contains commits but no new checkpoint, and `S2 == S1`: return the
    ///     existing snapshot.
    ///   - **F.** Listing contains new commits (no new checkpoint, or fall through from D.2): run
    ///     lightweight P+M replay on commits `> S1` and merge them into the existing log segment.
    ///
    /// Cases A and B are marked in `try_new_from_impl`; cases C through F are marked in
    /// `build_new_segment`.
    ///
    /// [`SnapshotBuilder::at_version`]: crate::snapshot::SnapshotBuilder::at_version
    /// [`SnapshotBuilder::with_max_catalog_version`]: crate::snapshot::SnapshotBuilder::with_max_catalog_version
    /// [`SnapshotBuilder::build`]: crate::snapshot::SnapshotBuilder::build
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all, fields(path = %existing_snapshot.table_root(), enable_call_frame, version, operation_id = %metric_context.operation_id, correlation_id = metric_context.correlation_id.as_deref().unwrap_or(""), incremental_replay = ?incremental_replay, built_as_latest = built_as_latest))]
    pub(super) fn try_new_from(
        existing_snapshot: Arc<Snapshot>,
        log_tail: Vec<ParsedLogPath>,
        engine: &dyn Engine,
        target_version: impl Into<Option<Version>>,
        max_catalog_version: Option<Version>,
        metric_context: SnapshotLoadMetricContext,
        incremental_replay: IncrementalReplay,
        checkpoint_handling: CheckpointHandling,
        built_as_latest: bool,
    ) -> Result<Arc<Self>> {
        let requested_version = target_version.into();
        let mut current_segment = None;
        let result = Self::try_new_from_impl(
            existing_snapshot.clone(),
            log_tail,
            engine,
            requested_version,
            max_catalog_version,
            &metric_context,
            incremental_replay,
            checkpoint_handling,
            built_as_latest,
            &mut current_segment,
        );
        result.inspect_err(|error| {
            error!(
                %error,
                ?existing_snapshot,
                log_segment = ?current_segment.as_ref().unwrap_or(&existing_snapshot.log_segment),
                ?metric_context,
                ?incremental_replay,
                ?checkpoint_handling,
                built_as_latest,
                "failed to update snapshot"
            );
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn try_new_from_impl(
        existing_snapshot: Arc<Snapshot>,
        log_tail: Vec<ParsedLogPath>,
        engine: &dyn Engine,
        requested_version: Option<Version>,
        max_catalog_version: Option<Version>,
        metric_context: &SnapshotLoadMetricContext,
        incremental_replay: IncrementalReplay,
        checkpoint_handling: CheckpointHandling,
        built_as_latest: bool,
        current_segment: &mut Option<LogSegment>,
    ) -> Result<Arc<Self>> {
        let existing_snapshot_version = existing_snapshot.version();
        if let Some(requested_version) = requested_version {
            tracing::Span::current().record("version", requested_version);
            // Case A: re-requesting the same version.
            if requested_version == existing_snapshot_version {
                // TODO(#3833): Promote cached freshness for latest requests.
                // TODO(#3845): Preserve publication evidence from the supplied tail before reuse.
                let built_as_latest = existing_snapshot.built_as_latest
                    && max_catalog_version.is_none_or(|max| max <= existing_snapshot_version);
                debug!(
                    built_as_latest,
                    "Reusing snapshot: requested version matches existing version"
                );
                return Ok(Self::reuse_with_build_metadata(
                    &existing_snapshot,
                    built_as_latest,
                    existing_snapshot.skipped_new_checkpoints,
                ));
            }
            // Case B: incremental path only moves forward.
            if requested_version < existing_snapshot_version {
                return Err(KernelError::Generic(format!(
                    "Requested snapshot version {requested_version} is older than snapshot \
                    hint version {existing_snapshot_version}"
                ))
                .into());
            }
        } else {
            tracing::Span::current().record("version", existing_snapshot_version);
        }

        let skipped_new_checkpoints = checkpoint_handling == CheckpointHandling::Ignore;

        // Assemble the new segment as one fallible unit so a load failure emits exactly once, via
        // the `inspect_err` below.
        let segment_load_start = std::time::Instant::now();
        let (combined_log_segment, new_end_version) = match Self::build_new_segment(
            engine,
            &existing_snapshot,
            log_tail,
            requested_version,
            checkpoint_handling,
        )
        .inspect_err(|_| {
            emit_log_segment_load_failure(metric_context, segment_load_start.elapsed())
        })? {
            NewSegment::Unchanged => {
                // The builder reaches this branch without an effective target: neither an
                // explicit version nor a catalog bound can contradict the latest claim.
                let built_as_latest = existing_snapshot.built_as_latest || built_as_latest;
                debug!(
                    built_as_latest,
                    "Reusing snapshot: no newer table state found"
                );
                return Ok(Self::reuse_with_build_metadata(
                    &existing_snapshot,
                    built_as_latest,
                    skipped_new_checkpoints,
                ));
            }
            NewSegment::Rebuild(new_log_segment) => {
                debug!(
                    from_version = existing_snapshot_version,
                    to_version = new_log_segment.end_version,
                    checkpoint_version = ?new_log_segment.checkpoint_version,
                    "Rebuilding snapshot: checkpoint is newer than existing snapshot"
                );
                emit_log_segment_load(
                    metric_context,
                    &new_log_segment,
                    segment_load_start.elapsed(),
                );
                // The nested constructor reports the rebuild failure; this span also reports the
                // failed incremental operation.
                let segment = current_segment.insert(new_log_segment);
                let PreparedSnapshot {
                    table_configuration,
                    crc,
                    #[cfg(feature = "adaptive-metadata-in-dev")]
                    captured_checkpoint_action,
                    #[cfg(feature = "adaptive-metadata-in-dev")]
                    last_manifest_commit,
                } = Self::prepare_new_from_log_segment(
                    existing_snapshot.table_root(),
                    segment,
                    engine,
                    metric_context,
                    incremental_replay,
                    built_as_latest,
                )?;
                let log_segment = current_segment
                    .take()
                    .ok_or_else(|| KernelError::internal_error("Missing prepared log segment"))?;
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
                return Ok(Arc::new(snapshot));
            }
            NewSegment::Combined(combined_log_segment) => {
                debug!(
                    from_version = existing_snapshot_version,
                    to_version = combined_log_segment.end_version,
                    checkpoint_version = ?combined_log_segment.checkpoint_version,
                    "Advancing snapshot using existing table state"
                );
                emit_log_segment_load(
                    metric_context,
                    &combined_log_segment,
                    segment_load_start.elapsed(),
                );
                let new_end_version = combined_log_segment.end_version;
                (combined_log_segment, new_end_version)
            }
        };
        let combined_log_segment = current_segment.insert(combined_log_segment);

        // Advance the latest available base (the existing snapshot's in-memory CRC, or a newer
        // on-disk CRC the combined segment carries) to the new end version, subject to
        // `incremental_replay`. Time from here so the CRC-advance cost lands in the P&M duration,
        // matching the fresh path.
        let pm_start = std::time::Instant::now();
        let base_crc = combined_log_segment
            .pick_latest_base_crc(engine, existing_snapshot.base_crc(), metric_context)
            .inspect_err(|_| {
                emit_protocol_metadata_load_failure(metric_context, pm_start.elapsed())
            })?;
        let crc_at_version = combined_log_segment
            .try_build_crc_within_budget(engine, base_crc.as_ref(), incremental_replay)
            .inspect_err(|_| {
                emit_protocol_metadata_load_failure(metric_context, pm_start.elapsed())
            })?;

        let existing_table_config = existing_snapshot.table_configuration();
        let resolution = match &crc_at_version {
            Some((crc, source)) => {
                // If we were able to build a new CRC, then re-use it for TableConfiguration
                // creation, keeping only the P&M that changed.
                let mut resolution = PmResolution::from_crc(crc, *source);
                resolution
                    .metadata
                    .take_if(|m| m == existing_table_config.metadata());
                resolution
                    .protocol
                    .take_if(|p| p == existing_table_config.protocol());
                resolution
            }
            None => {
                // No incremental CRC to reuse: there was no base CRC, or advancing it was out of
                // budget (note: we have *not* yet scanned any log files). Replay the new commits
                // `(existing_snapshot_version, end]` for P&M, rooted at the base CRC when it is
                // newer than the existing snapshot (else the existing snapshot is the baseline).
                let newer_base = base_crc
                    .as_ref()
                    .filter(|c| c.version > existing_snapshot_version);
                // TODO(#3421): Classify missing replay-file failures as Delta errors using the
                // incremental replay context, preserving the original error sources.
                combined_log_segment
                    .segment_after_version(existing_snapshot_version)?
                    .read_protocol_metadata_opt(engine, newer_base)
                    .inspect_err(|_| {
                        emit_protocol_metadata_load_failure(metric_context, pm_start.elapsed())
                    })?
            }
        };
        emit_protocol_metadata_load(metric_context, resolution.source, pm_start.elapsed());
        debug!(
            source = ?resolution.source,
            base_crc_version = ?base_crc.as_ref().map(|crc| crc.version),
            crc_at_target = crc_at_version.is_some(),
            metadata_resolved = resolution.metadata.is_some(),
            protocol_resolved = resolution.protocol.is_some(),
            "Resolved incremental snapshot metadata"
        );

        let table_configuration = TableConfiguration::try_new_from(
            existing_table_config,
            resolution.metadata,
            resolution.protocol,
            new_end_version,
        )?;

        tracing::Span::current().record("version", table_configuration.version());
        let crc = Self::validate_configuration_and_crc(
            combined_log_segment,
            &table_configuration,
            crc_at_version.map(|(crc, _)| crc).or(base_crc),
        )?;
        let log_segment = current_segment
            .take()
            .ok_or_else(|| KernelError::internal_error("Missing prepared log segment"))?;
        let mut snapshot = Self::new_with_validated_crc(
            log_segment,
            table_configuration,
            crc,
            built_as_latest,
            skipped_new_checkpoints,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            resolution.captured_checkpoint_action,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            resolution.last_manifest_commit,
        );
        snapshot.retained_checkpoint_type = existing_snapshot
            .checkpoint_type_for_parts(&snapshot.log_segment.listed.checkpoint_parts);
        Ok(Arc::new(snapshot))
    }

    // ============================================================================
    // Helpers
    // ============================================================================

    /// List the log after the existing snapshot and assemble the new [`NewSegment`] for this
    /// incremental update. Returns a non-failure [`NewSegment`] on the C/D.1/E/F cases; a
    /// propagated `Err` is a genuine listing/assembly failure.
    fn build_new_segment(
        engine: &dyn Engine,
        existing_snapshot: &Snapshot,
        log_tail: Vec<ParsedLogPath>,
        requested_version: Option<Version>,
        checkpoint_handling: CheckpointHandling,
    ) -> Result<NewSegment> {
        let existing_log_segment = existing_snapshot.log_segment();
        let existing_snapshot_version = existing_snapshot.version();
        existing_log_segment.require_original_commits()?;
        let log_root = existing_log_segment.log_root.clone();
        let storage = engine.storage_handler();

        let listing_base_version = match checkpoint_handling {
            CheckpointHandling::Adopt => {
                // Start listing just after the previous segment's checkpoint, if any.
                existing_log_segment.checkpoint_version.unwrap_or(0)
            }
            CheckpointHandling::Ignore => {
                // TODO(#3269): If Ignore retains checkpoints, list from the existing checkpoint as
                //              Adopt does and filter already-held commits before combining.
                // Today Ignore discards checkpoints, so start after the snapshot to avoid relisting
                // commits already held by the existing segment.
                existing_snapshot_version
            }
        };
        let Some(listing_start) = listing_base_version.checked_add(1) else {
            // No version can follow Version::MAX.
            return Ok(NewSegment::Unchanged);
        };
        let new_listed_files = LogSegmentFiles::list_with_checkpoint_handling(
            storage.as_ref(),
            &log_root,
            log_tail,
            Some(listing_start),
            requested_version,
            checkpoint_handling,
        )?;

        // NB: we need to check both checkpoints and commits since we filter commits at and below
        // the checkpoint version. Example: if we have a checkpoint + commit at version 1, the log
        // listing above will only return the checkpoint and not the commit.
        if new_listed_files.ascending_commit_files().is_empty()
            && new_listed_files.checkpoint_parts().is_empty()
        {
            return match requested_version {
                // Case C.1: caller requested a specific version (necessarily >
                // existing_snapshot_version since cases A and B were handled above), but
                // no such commit exists in the log.
                Some(_) => Err(KernelError::MissingVersion(existing_snapshot_version + 1).into()),
                // Case C.2: no new commits and no explicit target; latest is existing.
                // TODO(#3845): Define publication refresh when cached versions are not listed.
                None => Ok(NewSegment::Unchanged),
            };
        }

        // TODO(#3851): Combine cached staged history before validating a new listing, including
        // requests with a shortened or absent catalog tail.
        // TODO(#3834): Validate the leading replay boundary without a covering checkpoint.
        // create a log segment just from existing_checkpoint.version -> new_version
        // OR could be from 1 -> new_version
        // Save the latest_commit before moving new_listed_files
        let new_latest_commit_file = new_listed_files.latest_commit_file().clone();
        // Preserve observed hints through both checkpoint rebuilds and incremental replay.
        let mut new_log_segment = LogSegment::try_new_for_snapshot(
            new_listed_files,
            log_root.clone(),
            requested_version,
            existing_snapshot.last_checkpoint_hint().cloned(),
        )?;

        let new_end_version = new_log_segment.end_version;
        if new_end_version < existing_snapshot_version {
            return Err(KernelError::invalid_log_segment(format!(
                "Unexpected state: the newest version in the log {new_end_version} is \
                 older than the existing snapshot version {existing_snapshot_version}"
            ))
            .into());
        }
        if let Some(new_checkpoint_version) = new_log_segment.checkpoint_version
            && new_checkpoint_version > existing_snapshot_version
        {
            // Case D.1: checkpoint ahead of existing snapshot. Commits between
            // existing_snapshot_version+1 and new_checkpoint_version were filtered out
            // of the listing, so a full rebuild is required. The existing snapshot's CRC
            // is older than the new checkpoint and cannot apply, but a fresh on-disk CRC
            // at or above the new checkpoint still advances per `incremental_replay`.
            return Ok(NewSegment::Rebuild(new_log_segment));
        }
        // Not Case D.1. Fall through: Case E if the version did not advance and there is no
        // checkpoint; otherwise Case F (including D.2: checkpoint at or below the existing
        // snapshot).

        // Case E: no new checkpoint, version did not advance; return existing.
        if new_end_version == existing_snapshot_version
            && new_log_segment.checkpoint_version.is_none()
        {
            // We must check checkpoint_version here: if a checkpoint at or below the existing
            // snapshot version was discovered, we still need to fall through to advance the
            // checkpoint base even though the version did not change.
            // TODO(#3845): Preserve observed publication evidence when the version is unchanged.
            return Ok(NewSegment::Unchanged);
        }

        // Case F: lightweight P+M replay on new commits, merge with existing segment.
        // (Also reached from Case D.2 when a checkpoint at or below the existing snapshot
        // version was discovered.)
        //
        // The example below illustrates Case D.2 -> F.
        #[rustfmt::skip]
        // Example: existing segment = checkpoint@v0 + commit@v1, v2, v3
        //          existing_snapshot_version = v3, listing_start = v1
        //          target=v4, new checkpoint@v2 written since last build (Case D.2 -> F):
        //
        //    listing:          commit@v1, then checkpoint@v2 + commit@v3, v4
        //                      (checkpoint flush drops v1)
        //    new segment:      checkpoint@v2 + commit@v3, v4
        //    after dedup:      drop commit@v3 (already in existing snapshot)
        //                      -> ascending_commit_files = [commit@v4]
        //    commit@v3 is not lost: the existing segment contributes it below
        //    (existing commits above checkpoint@v2 = [commit@v3])
        //    combined segment: checkpoint@v2 + commit@v3 (from existing) + commit@v4 (from new)
        //    checkpoint@v2 is kept in checkpoint_parts to advance the listing base.
        new_log_segment
            .listed
            .ascending_commit_files
            .retain(|log_path| existing_snapshot_version < log_path.version);
        // Deduplicate compaction files the same way: the new listing re-lists from
        // checkpoint_version, so it includes compaction files already in the existing segment.
        // Note: This removes all _new_ compaction files that start at or before
        // `existing_snapshot_version`, which may drop useful compaction files that span
        // across the old/new boundary (e.g. a new compaction(1, 3) when
        // existing_snapshot_version=2). This is conservative but safe.
        new_log_segment
            .listed
            .ascending_compaction_files
            .retain(|log_path| existing_snapshot_version < log_path.version);

        // The CRC file the combined segment carries on disk.
        let crc_file = Self::resolve_crc_file(&new_log_segment, existing_log_segment);

        // Combine existing and new log segments. When the new listing found a checkpoint at or
        // below the existing snapshot version, trim existing commits and compaction files
        // already covered by it; otherwise keep all existing files.
        let new_checkpoint_version = new_log_segment.checkpoint_version;
        let mut ascending_commit_files = Self::files_after_checkpoint(
            &existing_log_segment.listed.ascending_commit_files,
            new_checkpoint_version,
        );
        ascending_commit_files.extend(new_log_segment.listed.ascending_commit_files);
        let mut ascending_compaction_files = Self::files_after_checkpoint(
            &existing_log_segment.listed.ascending_compaction_files,
            new_checkpoint_version,
        );
        ascending_compaction_files.extend(new_log_segment.listed.ascending_compaction_files);

        // When the new listing found a checkpoint at or below the existing snapshot version,
        // advance the base so future listings start from new_checkpoint_version+1; otherwise
        // preserve the existing base.
        // Incremental listing does not read hints; reuse any hint published by the snapshot.
        // LogSegment::checkpoint_hint checks that it matches the selected checkpoint.
        let new_checkpoint_parts = if new_checkpoint_version.is_some() {
            new_log_segment.listed.checkpoint_parts.clone()
        } else {
            existing_log_segment.listed.checkpoint_parts.clone()
        };
        let combined_log_segment = LogSegment::try_new_for_snapshot(
            LogSegmentFiles {
                ascending_commit_files,
                ascending_compaction_files,
                checkpoint_parts: new_checkpoint_parts,
                latest_crc_file: crc_file,
                // In Case F there are new commits (new_end_version > existing_snapshot_version
                // with no new checkpoint), so the new listing's `latest_commit_file` is always
                // `Some(commit @ new_end_version)` and matches the combined snapshot version.
                latest_commit_file: new_latest_commit_file,
                max_published_version: new_log_segment
                    .listed
                    .max_published_version
                    .max(existing_log_segment.listed.max_published_version),
            },
            log_root,
            requested_version,
            existing_snapshot.last_checkpoint_hint().cloned(),
        )?;

        Ok(NewSegment::Combined(combined_log_segment))
    }

    /// Reuses the snapshot when its build flags match, otherwise copies its retained state.
    ///
    /// The source is unchanged. Populated caches are preserved, and uninitialized cache cells
    /// resolve independently.
    fn reuse_with_build_metadata(
        existing: &Arc<Snapshot>,
        built_as_latest: bool,
        skipped_new_checkpoints: bool,
    ) -> Arc<Snapshot> {
        if existing.built_as_latest == built_as_latest
            && existing.skipped_new_checkpoints == skipped_new_checkpoints
        {
            return existing.clone();
        }
        Arc::new(Self {
            span: existing.span.clone(),
            log_segment: existing.log_segment.clone(),
            table_configuration: existing.table_configuration.clone(),
            crc: existing.crc.clone(),
            built_as_latest,
            skipped_new_checkpoints,
            retained_checkpoint_type: existing.retained_checkpoint_type,
            published_checkpoint_hint: existing.published_checkpoint_hint.clone(),
            #[cfg(feature = "declarative-plans")]
            checkpoint_info: existing.checkpoint_info.clone(),
            #[cfg(feature = "declarative-plans")]
            checkpoint_info_init: Default::default(),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_action: existing.checkpoint_action.clone(),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            last_manifest_commit: existing.last_manifest_commit.clone(),
        })
    }

    /// Determine the on-disk CRC file the combined segment should carry.
    ///
    /// Prefers the new segment's CRC; falls back to the existing segment's CRC if and only if
    /// its version is >= the new segment's checkpoint version, so the fallback never violates the
    /// [`LogSegmentFiles`] invariant `crc.version >= checkpoint.version` (enforced in
    /// [`LogSegment::try_new`]).
    fn resolve_crc_file(
        new_log_segment: &LogSegment,
        existing_log_segment: &LogSegment,
    ) -> Option<ParsedLogPath> {
        let crc_satisfies_new_ckpt = |crc: &ParsedLogPath| {
            new_log_segment
                .checkpoint_version
                .is_none_or(|ckpt_v| crc.version >= ckpt_v)
        };
        let existing_crc_file = existing_log_segment
            .listed
            .latest_crc_file
            .clone()
            .filter(crc_satisfies_new_ckpt);
        new_log_segment
            .listed
            .latest_crc_file
            .clone()
            .or(existing_crc_file)
    }

    /// Filters `files` to only those with version above `checkpoint_version`, or clones all if
    /// `checkpoint_version` is `None`.
    fn files_after_checkpoint(
        files: &[ParsedLogPath],
        checkpoint_version: Option<Version>,
    ) -> Vec<ParsedLogPath> {
        match checkpoint_version {
            Some(ckpt_v) => files
                .iter()
                .filter(|f| f.version > ckpt_v)
                .cloned()
                .collect(),
            None => files.to_vec(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use rstest::rstest;
    use serde_json::json;
    use test_utils::table_builder::TestTableBuilder;
    #[cfg(feature = "declarative-plans")]
    use test_utils::table_builder::{FeatureSet, LogState};
    use test_utils::{LoggingTest, add_commit, delta_path_for_version};
    use url::Url;

    use super::*;
    use crate::actions::Protocol;
    #[cfg(feature = "declarative-plans")]
    use crate::actions::{ADD_FIELD, REMOVE_FIELD, get_all_actions_schema, get_commit_schema};
    use crate::arrow::array::StringArray;
    use crate::arrow::record_batch::RecordBatch;
    use crate::commit_range::CommitRange;
    use crate::engine::arrow_data::ArrowEngineData;
    #[cfg(feature = "declarative-plans")]
    use crate::engine::arrow_data::EngineDataArrowExt as _;
    use crate::engine::sync::SyncEngine;
    #[cfg(feature = "declarative-plans")]
    use crate::last_checkpoint_hint::LastCheckpointHint;
    use crate::metrics::{
        LogSegmentLoadSuccess, LogSegmentLoadType, MetricEvent, MetricId,
        ProtocolMetadataLoadSuccess, ProtocolMetadataSource,
    };
    use crate::object_store::ObjectStoreExt as _;
    use crate::object_store::memory::InMemory;
    use crate::parquet::arrow::ArrowWriter;
    use crate::path::LogPathFileType;
    use crate::schema::schema;
    #[cfg(feature = "declarative-plans")]
    use crate::schema::{SchemaRef, schema_ref};
    use crate::snapshot::{CheckpointWriteResult, commit};
    #[cfg(feature = "declarative-plans")]
    use crate::unit_test_utils::plans::{execute_plan, json_rows};
    use crate::unit_test_utils::{
        Action, CapturingReporter, install_thread_local_metrics_reporter, serialize_actions,
        string_array_to_engine_data,
    };
    use crate::{DeltaErrorCondition, Engine, Error, KernelResult, Result};

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    fn checkpoint_cache_survives_build_metadata_changes(
        #[values(false, true)] initialized: bool,
    ) -> Result<()> {
        // Given: a latest snapshot with either a completed or an empty checkpoint cache.
        let (engine, snapshot, _tempdir) =
            crate::unit_test_utils::load_test_table("v1-multi-part-struct-stats-only")?;
        let before = if initialized {
            snapshot.reader().get_checkpoint_info(engine.as_ref())?
        } else {
            None
        };
        assert_eq!(before.is_some(), initialized);
        let no_executor =
            crate::engine::DelegatingEngine::new(engine.clone()).without_plan_executor();

        // When: a refresh changes only build policy, then its getter runs without an executor.
        let refreshed = Snapshot::builder_from(snapshot.clone())
            .skip_new_checkpoints()
            .build(engine.as_ref())?;
        let cached = refreshed.reader().get_checkpoint_info(&no_executor);

        // Then: the copied view retains completed metadata while keeping empty caches independent.
        assert!(!Arc::ptr_eq(&snapshot, &refreshed));
        assert!(!snapshot.skipped_new_checkpoints());
        assert!(refreshed.skipped_new_checkpoints());
        if let Some(before) = before {
            assert!(Arc::ptr_eq(&before, &cached?.unwrap()));
        } else {
            assert!(cached.is_err());
            // When / Then: initializing the copy leaves the original unresolved.
            refreshed.reader().get_checkpoint_info(engine.as_ref())?;
            assert!(snapshot.cached_checkpoint_info().is_none());
        }
        Ok(())
    }

    // ============================================================================
    // Helpers
    // ============================================================================

    // Action builders for incremental-snapshot tests. Centralized so commit setup stays
    // consistent across tests (e.g. the schema matches `make_test_crc_json`).
    fn protocol_action(min_reader: u32, min_writer: u32) -> serde_json::Value {
        json!({"protocol": {"minReaderVersion": min_reader, "minWriterVersion": min_writer}})
    }

    fn metadata_action(configuration: serde_json::Value) -> serde_json::Value {
        json!({
            "metaData": {
                "id": "test-id",
                "format": {"provider": "parquet", "options": {}},
                "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}",
                "partitionColumns": [],
                "configuration": configuration,
                "createdTime": 1587968585495i64,
            }
        })
    }

    fn add_action(path: &str) -> serde_json::Value {
        json!({
            "add": {
                "path": path,
                "partitionValues": {},
                "size": 100,
                "modificationTime": 1000,
                "dataChange": true,
            }
        })
    }

    // Helper: create a minimal test table with commits 0..num_commits.
    async fn setup_test_table_with_commits(
        table_root: impl AsRef<str>,
        store: &InMemory,
        num_commits: u64,
    ) -> KernelResult<()> {
        // Commit 0: protocol + metadata + first file.
        commit(
            table_root.as_ref(),
            store,
            0,
            vec![
                protocol_action(1, 2),
                metadata_action(json!({})),
                add_action("file1.parquet"),
            ],
        )
        .await;

        // Additional commits with just add actions.
        for i in 1..num_commits {
            let path = format!("file{}.parquet", i + 1);
            commit(table_root.as_ref(), store, i, vec![add_action(&path)]).await;
        }
        Ok(())
    }

    // Helper: write a compaction file
    async fn write_compaction_file(store: &InMemory, start: u64, end: u64) -> KernelResult<()> {
        let content = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
        store
            .put(
                &test_utils::compacted_log_path_for_versions(start, end, "json"),
                content.into(),
            )
            .await?;
        Ok(())
    }

    struct IncrementalSnapshotTestContext {
        store: Arc<InMemory>,
        url: Url,
        engine: Arc<SyncEngine>,
    }

    fn setup_incremental_snapshot_test() -> KernelResult<IncrementalSnapshotTestContext> {
        let store = Arc::new(InMemory::new());
        let url = Url::parse("memory:///")?;
        let engine = Arc::new(SyncEngine::new_with_store(store.clone()));

        Ok(IncrementalSnapshotTestContext { store, url, engine })
    }

    /// Compares two Snapshots field-by-field. LogSegment fields are compared individually,
    /// intentionally skipping `last_checkpoint_metadata` which is only populated on the
    /// from-scratch path (via `_last_checkpoint` hint) and not on the incremental update path.
    fn compare_snapshots(left: &Snapshot, right: &Snapshot) {
        assert_eq!(left.table_configuration, right.table_configuration);
        assert_eq!(left.log_segment.end_version, right.log_segment.end_version);
        assert_eq!(
            left.log_segment.checkpoint_version,
            right.log_segment.checkpoint_version
        );
        assert_eq!(left.log_segment.log_root, right.log_segment.log_root);
        assert_eq!(left.log_segment.listed, right.log_segment.listed);
    }

    // CRC JSON for the standard test table (see `setup_test_table_with_commits`).
    fn make_test_crc_json(table_size_bytes: i64, num_files: i64) -> serde_json::Value {
        json!({
            "tableSizeBytes": table_size_bytes,
            "numFiles": num_files,
            "numMetadata": 1,
            "numProtocol": 1,
            "protocol": {"minReaderVersion": 1, "minWriterVersion": 2},
            "metadata": {
                "id": "test-id",
                "format": {"provider": "parquet", "options": {}},
                "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}",
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 1587968585495i64
            }
        })
    }

    // ============================================================================
    // Tests: try_new_from direct API
    // ============================================================================

    #[test]
    fn test_try_new_from_empty_log_tail() -> Result<()> {
        let table = TestTableBuilder::new().build().unwrap();
        let engine = SyncEngine::new_with_store(table.store().clone());

        let base_snapshot = Snapshot::builder_for(table.table_root())
            .at_version(0)
            .build(&engine)?;

        let result = Snapshot::try_new_from(
            base_snapshot.clone(),
            vec![],
            &engine,
            None,
            None,
            SnapshotLoadMetricContext::for_test(),
            IncrementalReplay::Disabled,
            CheckpointHandling::Adopt,
            true, /* built_as_latest */
        )?;
        assert_eq!(result, base_snapshot);
        // `PartialEq` ignores `built_as_latest`, so assert it explicitly.
        assert!(result.is_built_as_latest());

        Ok(())
    }

    #[tokio::test]
    async fn test_try_new_from_latest_commit_preservation() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let url = Url::parse("memory:///").map_err(KernelError::from)?;
        let engine = SyncEngine::new_with_store(store.clone());

        let base_commit = [
            Action::Protocol(Protocol::try_new_legacy(1, 2)?),
            crate::unit_test_utils::metadata_action("test-id", &schema! {}, 1587968585495),
        ];
        add_commit(
            url.as_str(),
            store.as_ref(),
            0,
            serialize_actions(base_commit),
        )
        .await
        .unwrap();

        // Use raw JSON to keep these actions timestamp-only; typed CommitInfo adds other fields.
        commit(
            url.as_str(),
            store.as_ref(),
            1,
            vec![json!({"commitInfo": {"timestamp": 1234}})],
        )
        .await;
        commit(
            url.as_str(),
            store.as_ref(),
            2,
            vec![json!({"commitInfo": {"timestamp": 5678}})],
        )
        .await;

        let base_snapshot = Snapshot::builder_for(url.as_str())
            .at_version(1)
            .build(&engine)?;

        assert_eq!(
            base_snapshot
                .log_segment
                .listed
                .latest_commit_file
                .as_ref()
                .map(|f| f.version),
            Some(1)
        );

        let commit_2_url = url
            .join("_delta_log/")
            .map_err(KernelError::from)?
            .join("00000000000000000002.json")
            .map_err(KernelError::from)?;
        let file_meta = crate::FileMeta {
            location: commit_2_url,
            last_modified: 1234567890,
            size: 100,
        };
        let parsed_path = ParsedLogPath::new(file_meta)
            .ok_or_else(|| KernelError::Generic("Failed to parse log path".to_string()))?;
        let log_tail = vec![parsed_path];

        let new_snapshot = Snapshot::try_new_from(
            base_snapshot.clone(),
            log_tail,
            &engine,
            Some(2),
            None,
            SnapshotLoadMetricContext::for_test(),
            IncrementalReplay::Disabled,
            CheckpointHandling::Adopt,
            false, /* built_as_latest */
        )?;

        assert_eq!(
            new_snapshot
                .log_segment
                .listed
                .latest_commit_file
                .as_ref()
                .map(|f| f.version),
            Some(2)
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_try_new_from_version_boundary_cases() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let table_root = "memory:///test_table/";
        let engine = SyncEngine::new_with_store(store.clone());

        // Create commits
        let base_commit = vec![
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
            json!({
                "metaData": {
                    "id": "test-id",
                    "format": {"provider": "parquet", "options": {}},
                    "schemaString": "{\"type\":\"struct\",\"fields\":[]}",
                    "partitionColumns": [],
                    "configuration": {},
                    "createdTime": 1587968585495i64
                }
            }),
        ];

        commit(table_root, store.as_ref(), 0, base_commit).await;
        commit(
            table_root,
            store.as_ref(),
            1,
            vec![json!({"commitInfo": {"timestamp": 1234}})],
        )
        .await;

        let base_snapshot = Snapshot::builder_for(table_root)
            .at_version(1)
            .build(&engine)?;

        // Test requesting same version - should return same snapshot
        let same_version = Snapshot::try_new_from(
            base_snapshot.clone(),
            vec![],
            &engine,
            Some(1),
            None,
            SnapshotLoadMetricContext::for_test(),
            IncrementalReplay::Disabled,
            CheckpointHandling::Adopt,
            false, /* built_as_latest */
        )?;
        assert!(Arc::ptr_eq(&same_version, &base_snapshot));

        // Test requesting older version - should error
        let older_version = Snapshot::try_new_from(
            base_snapshot.clone(),
            vec![],
            &engine,
            Some(0),
            None,
            SnapshotLoadMetricContext::for_test(),
            IncrementalReplay::Disabled,
            CheckpointHandling::Adopt,
            false, /* built_as_latest */
        );
        assert!(matches!(
            older_version,
            Err(Error::Kernel(KernelError::Generic(msg))) if msg.contains("older than snapshot hint version")
        ));

        Ok(())
    }

    // ============================================================================
    // Tests: incremental builder paths (Cases A/B/C/D.1/D.2/E/F)
    // ============================================================================

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refreshed_snapshot_reads_sidecars_after_classic_checkpoint_replacement(
        #[values(false, true)] declarative: bool,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        // GIVEN: a V2-enabled table and a future classic V1 checkpoint with its schema in the hint.
        let table = TestTableBuilder::new()
            .with_features(FeatureSet::new().v2_checkpoint())
            .with_log_state(LogState::with_latest_version(5))
            .with_data(1, 1)
            .build()?;
        let engine = SyncEngine::new_with_store(table.store().clone());
        let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
        let batches = snapshot
            .create_checkpoint_writer(&engine)?
            .checkpoint_data(&engine)?
            .map(|batch| batch?.apply_selection_vector()?.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;
        let mut rows = json_rows(&batches, false)?;
        rows.retain(|row| row.get("checkpointMetadata").is_none());
        let mut expected: Vec<_> = rows
            .iter()
            .filter_map(|row| row.get("add"))
            .map(|add| add["path"].as_str().unwrap().to_owned())
            .collect();
        expected.sort();
        assert_eq!(expected.len(), 5);
        let parquet_bytes =
            |rows: &[serde_json::Value], schema: SchemaRef| -> KernelResult<Vec<u8>> {
                let strings = StringArray::from_iter_values(rows.iter().map(ToString::to_string));
                let data = engine
                    .json_handler()
                    .parse_json(string_array_to_engine_data(strings), schema)?;
                let batch: RecordBatch = ArrowEngineData::try_from_engine_data(data)?.into();
                Ok(test_utils::record_batch_to_bytes(&batch))
            };
        let checkpoint_path = delta_path_for_version(5, "checkpoint.parquet");
        let old_schema = get_commit_schema().clone();
        let bytes = parquet_bytes(&rows, old_schema.clone())?;
        let hint = LastCheckpointHint {
            version: 5,
            size: rows.len() as i64,
            size_in_bytes: Some(bytes.len() as i64),
            checkpoint_schema: Some(old_schema),
            ..Default::default()
        };
        table.store().put(&checkpoint_path, bytes.into()).await?;
        table
            .store()
            .put(
                &"_delta_log/_last_checkpoint".into(),
                serde_json::to_vec(&hint)?.into(),
            )
            .await?;
        let bounded = Snapshot::builder_for(table.table_root())
            .at_version(1)
            .build(&engine)?;
        assert_eq!(bounded.last_checkpoint_hint(), Some(&hint));
        assert!(bounded.log_segment().checkpoint_version.is_none());

        // WHEN: a racing writer replaces that same classic path with equivalent V2 sidecars.
        let (sidecar_rows, mut root_rows): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .partition(|row| row.get("add").is_some() || row.get("remove").is_some());
        let sidecar = "00000000-0000-0000-0000-000000000005.parquet";
        let bytes = parquet_bytes(&sidecar_rows, schema_ref! { (&ADD_FIELD), (&REMOVE_FIELD) })?;
        let sidecar_size = bytes.len();
        table
            .store()
            .put(
                &format!("_delta_log/_sidecars/{sidecar}").into(),
                bytes.into(),
            )
            .await?;
        root_rows.extend([
            json!({"checkpointMetadata": {"version": 5}}),
            json!({"sidecar": {"path": sidecar, "sizeInBytes": sidecar_size, "modificationTime": 0}}),
        ]);
        // Nullable, all-null Add fields in the root are valid; the live files are in the sidecar.
        let bytes = parquet_bytes(&root_rows, get_all_actions_schema().clone())?;
        table.store().put(&checkpoint_path, bytes.into()).await?;
        add_commit(
            table.table_root(),
            table.store().as_ref(),
            6,
            r#"{"commitInfo":{}}"#.into(),
        )
        .await?;
        let refreshed = Snapshot::builder_from(bounded)
            .at_version(6)
            .build(&engine)?;
        let scan = refreshed.scan_builder().build()?;
        let mut actual = if declarative {
            let plan = scan.declarative_metadata_scan_plan(&engine)?.unwrap();
            json_rows(&execute_plan(&engine, plan)?, false)?
                .into_iter()
                .map(|row| row["add"]["path"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        } else {
            let mut paths = Vec::new();
            for batch in scan.scan_metadata(&engine)? {
                paths = batch?.visit_scan_files(paths, |paths, file| paths.push(file.path))?;
            }
            paths
        };

        // THEN: refresh preserves every live file instead of trusting the replaced V1 schema.
        actual.sort();
        assert_eq!(actual, expected);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_skip_new_checkpoints_preserves_checkpoint_history_across_updates() -> Result<()> {
        // ===== GIVEN =====
        let ctx = setup_incremental_snapshot_test()?;
        let table_root = ctx.url.as_str();

        commit(
            table_root,
            &ctx.store,
            0,
            vec![
                protocol_action(1, 1),
                metadata_action(json!({})),
                add_action("file0.parquet"),
            ],
        )
        .await;
        commit(table_root, &ctx.store, 1, vec![add_action("file1.parquet")]).await;
        Snapshot::builder_for(table_root)
            .at_version(1)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;

        commit(table_root, &ctx.store, 2, vec![add_action("file2.parquet")]).await;
        commit(table_root, &ctx.store, 3, vec![add_action("file3.parquet")]).await;
        let base = Snapshot::builder_for(table_root)
            .at_version(3)
            .build(ctx.engine.as_ref())?;
        assert_eq!(base.log_segment.checkpoint_version, Some(1));

        commit(
            table_root,
            &ctx.store,
            4,
            vec![
                protocol_action(1, 2),
                metadata_action(json!({"skip_new_checkpoints": "true"})),
            ],
        )
        .await;
        commit(table_root, &ctx.store, 5, vec![add_action("file5.parquet")]).await;
        Snapshot::builder_for(table_root)
            .at_version(5)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;
        commit(table_root, &ctx.store, 6, vec![add_action("file6.parquet")]).await;

        // ===== WHEN =====
        // Build one normal update and one that deliberately retains the full commit tail.
        let default_update = Snapshot::builder_from(base.clone())
            .at_version(6)
            .build(ctx.engine.as_ref())?;
        let updated = Snapshot::builder_from(base.clone())
            .at_version(6)
            .skip_new_checkpoints()
            .build(ctx.engine.as_ref())?;

        // ===== THEN =====
        // The retained snapshot keeps the original checkpoint and every commit needed by the range.
        assert_eq!(default_update.log_segment.checkpoint_version, Some(5));
        assert_eq!(updated.version(), 6);
        assert_eq!(updated.log_segment.checkpoint_version, Some(1));
        assert_eq!(
            updated.log_segment.listed.checkpoint_parts,
            base.log_segment.listed.checkpoint_parts
        );
        assert_eq!(
            updated.log_segment.last_checkpoint_metadata,
            base.log_segment.last_checkpoint_metadata
        );
        assert_eq!(
            updated
                .log_segment
                .listed
                .ascending_commit_files
                .iter()
                .map(|file| file.version)
                .collect::<Vec<_>>(),
            vec![2, 3, 4, 5, 6]
        );
        assert_eq!(
            updated
                .metadata_configuration()
                .get("skip_new_checkpoints")
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            updated
                .table_configuration()
                .protocol()
                .min_reader_version(),
            1
        );
        assert_eq!(
            updated
                .table_configuration()
                .protocol()
                .min_writer_version(),
            2
        );
        let range = CommitRange::builder_from(updated.clone(), 4).build(ctx.engine.as_ref())?;
        assert_eq!(range.start_version(), 4);
        assert_eq!(range.end_version(), 6);

        // ===== WHEN =====
        // Remove the first update's source commits, then advance from its retained file metadata.
        for version in 4..=6 {
            ctx.store
                .delete(&delta_path_for_version(version, "json"))
                .await
                .map_err(KernelError::from)?;
        }
        commit(table_root, &ctx.store, 7, vec![add_action("file7.parquet")]).await;
        let updated_again = Snapshot::builder_from(updated)
            .at_version(7)
            .skip_new_checkpoints()
            .build(ctx.engine.as_ref())?;

        // ===== THEN =====
        // The second update still carries the complete retained history through version 7.
        assert_eq!(
            updated_again
                .log_segment
                .listed
                .ascending_commit_files
                .iter()
                .map(|file| file.version)
                .collect::<Vec<_>>(),
            vec![2, 3, 4, 5, 6, 7]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_skip_new_checkpoints_preserves_incremental_builder_boundaries() -> Result<()> {
        // ===== GIVEN =====
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 2).await?;
        let base = Snapshot::builder_for(ctx.url.as_str())
            .at_version(1)
            .build(ctx.engine.as_ref())?;

        // ===== WHEN =====
        // Ask for the latest snapshot when the input is already latest.
        let unchanged = Snapshot::builder_from(base.clone())
            .skip_new_checkpoints()
            .build(ctx.engine.as_ref())?;

        // ===== THEN =====
        // The reused snapshot records the requested checkpoint policy and latest-version status.
        assert_eq!(unchanged, base);
        assert!(unchanged.is_built_as_latest());
        assert!(unchanged.skipped_new_checkpoints());

        // ===== WHEN =====
        let refreshed = Snapshot::builder_from(unchanged).build(ctx.engine.as_ref())?;

        // ===== THEN =====
        // A normal update replaces the previous build policy even when the version is unchanged.
        assert!(!refreshed.skipped_new_checkpoints());

        // ===== WHEN =====
        // Request the existing snapshot's version explicitly.
        let pinned = Snapshot::builder_from(base.clone())
            .at_version(1)
            .skip_new_checkpoints()
            .build(ctx.engine.as_ref())?;

        // ===== THEN =====
        assert!(Arc::ptr_eq(&pinned, &base));
        assert!(!pinned.skipped_new_checkpoints());

        // ===== WHEN =====
        let older = Snapshot::builder_from(base.clone())
            .at_version(0)
            .skip_new_checkpoints()
            .build(ctx.engine.as_ref())
            .expect_err("an incremental update cannot move backward");

        // ===== THEN =====
        assert!(
            older
                .to_string()
                .contains("older than snapshot hint version")
        );

        // ===== WHEN =====
        let unavailable = Snapshot::builder_from(base.clone())
            .at_version(2)
            .skip_new_checkpoints()
            .build(ctx.engine.as_ref())
            .expect_err("version 2 does not exist");

        // ===== THEN =====
        assert!(matches!(
            unavailable,
            Error::Kernel(KernelError::MissingVersion(2))
        ));

        // ===== WHEN =====
        commit(
            ctx.url.as_str(),
            &ctx.store,
            2,
            vec![add_action("file2.parquet")],
        )
        .await;
        let partially_available = Snapshot::builder_from(base)
            .at_version(3)
            .skip_new_checkpoints()
            .build(ctx.engine.as_ref())
            .expect_err("version 3 is beyond the latest commit");

        // ===== THEN =====
        assert!(matches!(
            partially_available,
            Error::Kernel(KernelError::MissingVersion(3))
        ));

        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_full_scan_warns_when_snapshot_skipped_new_checkpoints(
        #[values(false, true)] skip_new_checkpoints: bool,
    ) -> Result<()> {
        // ===== GIVEN =====
        // Install before building the snapshot so its span and the scans' child spans share a
        // subscriber; otherwise a global subscriber set by a concurrent test owns the parent span.
        let logging = LoggingTest::new();
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 3).await?;
        let base = Snapshot::builder_for(ctx.url.as_str())
            .at_version(0)
            .build(ctx.engine.as_ref())?;
        let builder = Snapshot::builder_from(base).at_version(2);
        let snapshot = if skip_new_checkpoints {
            builder.skip_new_checkpoints().build(ctx.engine.as_ref())?
        } else {
            builder.build(ctx.engine.as_ref())?
        };
        assert_eq!(snapshot.skipped_new_checkpoints(), skip_new_checkpoints);

        // ===== WHEN =====
        // Build an incremental scan, which consumes exactly the caller-selected commit range.
        let _incremental_scan = snapshot
            .clone()
            .incremental_scan_builder(0)
            .build(ctx.engine.as_ref())?;

        // ===== THEN =====
        assert!(!logging.logs().contains("skip_new_checkpoints()"));

        // ===== WHEN =====
        // Build a full scan, which may replay the extra commits retained by the snapshot.
        let _full_scan = snapshot.scan_builder().build()?;

        // ===== THEN =====
        assert_eq!(
            logging.logs().contains("skip_new_checkpoints()"),
            skip_new_checkpoints
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_checkpoint_clears_skipped_new_checkpoints_warning() -> Result<()> {
        // ===== GIVEN =====
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 3).await?;
        let base = Snapshot::builder_for(ctx.url.as_str())
            .at_version(0)
            .build(ctx.engine.as_ref())?;
        let snapshot = Snapshot::builder_from(base)
            .at_version(2)
            .skip_new_checkpoints()
            .build(ctx.engine.as_ref())?;

        // ===== WHEN =====
        let logging = LoggingTest::new();
        let _scan = snapshot.clone().scan_builder().build()?;

        // ===== THEN =====
        // Before reduction, a full scan warns about replaying the deliberately retained commits.
        assert!(logging.logs().contains("skip_new_checkpoints()"));
        drop(logging);

        // ===== WHEN =====
        // Writing a checkpoint produces a reduced snapshot rooted at that checkpoint.
        let (result, checkpointed) = snapshot.checkpoint(ctx.engine.as_ref(), None)?;

        // ===== THEN =====
        assert_eq!(result, CheckpointWriteResult::Written);
        assert!(!checkpointed.skipped_new_checkpoints());

        let logging = LoggingTest::new();
        let _scan = checkpointed.scan_builder().build()?;
        assert!(!logging.logs().contains("skip_new_checkpoints()"));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_skip_new_checkpoints_rejects_missing_history_hidden_by_newer_checkpoint()
    -> Result<()> {
        // ===== GIVEN =====
        let ctx = setup_incremental_snapshot_test()?;
        let table_root = ctx.url.as_str();
        setup_test_table_with_commits(table_root, &ctx.store, 6).await?;

        let base = Snapshot::builder_for(table_root)
            .at_version(1)
            .build(ctx.engine.as_ref())?;
        Snapshot::builder_for(table_root)
            .at_version(4)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;
        ctx.store
            .delete(&delta_path_for_version(3, "json"))
            .await
            .map_err(KernelError::from)?;

        // ===== WHEN =====
        // A normal update may use the checkpoint to bridge the missing pre-checkpoint commit.
        let default_update = Snapshot::builder_from(base.clone())
            .at_version(5)
            .build(ctx.engine.as_ref())?;

        // ===== THEN =====
        assert_eq!(default_update.log_segment.checkpoint_version, Some(4));

        // ===== WHEN =====
        // Retaining commits requires the full range instead of allowing the checkpoint bridge.
        let updated = Snapshot::builder_from(base)
            .at_version(5)
            .skip_new_checkpoints()
            .build(ctx.engine.as_ref());

        // ===== THEN =====
        let Error::Delta(error) = updated.unwrap_err() else {
            panic!("expected Delta error")
        };
        assert_eq!(
            error.condition(),
            DeltaErrorCondition::DeltaVersionsNotContiguous
        );
        let source = std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<KernelError>()
            .unwrap();
        assert!(matches!(
            source.without_backtrace(),
            KernelError::MissingVersion(3)
        ));

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_snapshot_picks_up_checkpoint_written_at_current_version() -> Result<()>
    {
        let ctx = setup_incremental_snapshot_test()?;

        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 2).await?;

        let snapshot_v1 = Snapshot::builder_for(ctx.url.as_str())
            .at_version(1)
            .build(ctx.engine.as_ref())?;
        assert_eq!(snapshot_v1.log_segment.checkpoint_version, None);

        snapshot_v1.clone().checkpoint(ctx.engine.as_ref(), None)?;

        let fresh = Snapshot::builder_for(ctx.url.as_str()).build(ctx.engine.as_ref())?;
        assert_eq!(fresh.version(), 1);
        assert_eq!(fresh.log_segment.checkpoint_version, Some(1));

        let updated = Snapshot::builder_from(snapshot_v1).build(ctx.engine.as_ref())?;
        assert_eq!(updated.version(), 1);
        assert_eq!(updated.log_segment.checkpoint_version, Some(1));
        compare_snapshots(&updated, &fresh);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_snapshot_picks_up_newer_checkpoint_below_current_version()
    -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;

        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 4).await?;

        Snapshot::builder_for(ctx.url.as_str())
            .at_version(1)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;

        let snapshot_v3 = Snapshot::builder_for(ctx.url.as_str())
            .at_version(3)
            .build(ctx.engine.as_ref())?;
        assert_eq!(snapshot_v3.log_segment.checkpoint_version, Some(1));

        Snapshot::builder_for(ctx.url.as_str())
            .at_version(2)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;

        let fresh = Snapshot::builder_for(ctx.url.as_str()).build(ctx.engine.as_ref())?;
        assert_eq!(fresh.version(), 3);
        assert_eq!(fresh.log_segment.checkpoint_version, Some(2));

        let updated = Snapshot::builder_from(snapshot_v3).build(ctx.engine.as_ref())?;
        assert_eq!(updated.version(), 3);
        assert_eq!(updated.log_segment.checkpoint_version, Some(2));
        compare_snapshots(&updated, &fresh);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_explicit_same_version_request_keeps_existing_snapshot_after_checkpoint_write()
    -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;

        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 2).await?;

        let snapshot_v1 = Snapshot::builder_for(ctx.url.as_str())
            .at_version(1)
            .build(ctx.engine.as_ref())?;
        assert_eq!(snapshot_v1.log_segment.checkpoint_version, None);

        snapshot_v1.clone().checkpoint(ctx.engine.as_ref(), None)?;

        let refreshed = Snapshot::builder_for(ctx.url.as_str()).build(ctx.engine.as_ref())?;
        assert_eq!(refreshed.log_segment.checkpoint_version, Some(1));

        let pinned = Snapshot::builder_from(snapshot_v1.clone())
            .at_version(1)
            .build(ctx.engine.as_ref())?;
        assert!(Arc::ptr_eq(&pinned, &snapshot_v1));
        assert_eq!(pinned.log_segment.checkpoint_version, None);

        Ok(())
    }

    /// When a checkpoint at or below the existing snapshot version is discovered and commits
    /// between that checkpoint and the existing snapshot version contain P&M changes, the
    /// incremental update must preserve those P&M changes rather than regressing to the
    /// checkpoint's older P&M.
    ///
    /// Setup: initial checkpoint@v0 so listing_start=1. A checkpoint at v1 is written (discoverable
    /// since v1 >= listing_start). The P&M change at commit 2 lies between the new checkpoint (v1)
    /// and existing_snapshot_version (v3); the incremental update must preserve it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_checkpoint_at_or_below_snapshot_version_preserves_pm_from_commits_in_between()
    -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        let table_root = ctx.url.as_str();

        // Commit 0: initial protocol (1, 2) + metadata + first file.
        commit(
            table_root,
            &ctx.store,
            0,
            vec![
                protocol_action(1, 2),
                metadata_action(json!({})),
                add_action("file1.parquet"),
            ],
        )
        .await;
        // Commit 1: data-only add.
        commit(table_root, &ctx.store, 1, vec![add_action("file2.parquet")]).await;
        // Commit 2: protocol upgrade to (2, 5). This is the change the incremental update
        // must preserve rather than regressing to checkpoint@v1's older protocol.
        commit(table_root, &ctx.store, 2, vec![protocol_action(2, 5)]).await;
        // Commit 3: data-only add.
        commit(table_root, &ctx.store, 3, vec![add_action("file3.parquet")]).await;

        // Write initial checkpoint at v0 so that listing_start = v0+1 = 1.
        Snapshot::builder_for(table_root)
            .at_version(0)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;

        // Build snapshot at v3: has checkpoint@v0, protocol (2, 5) from commit 2.
        let snapshot_v3 = Snapshot::builder_for(table_root)
            .at_version(3)
            .build(ctx.engine.as_ref())?;
        assert_eq!(snapshot_v3.log_segment.checkpoint_version, Some(0));
        assert_eq!(
            snapshot_v3
                .table_configuration()
                .protocol()
                .min_reader_version(),
            2
        );
        assert_eq!(
            snapshot_v3
                .table_configuration()
                .protocol()
                .min_writer_version(),
            5
        );

        // Write a checkpoint at v1 (v1 >= listing_start=1, so it is discoverable).
        // This checkpoint captures only protocol (1, 2) from commit 0.
        Snapshot::builder_for(table_root)
            .at_version(1)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;

        // Commit 4: add file (new state beyond existing_snapshot_version=3).
        commit(table_root, &ctx.store, 4, vec![add_action("file4.parquet")]).await;

        // Incremental update from v3: listing starts from v1, discovers checkpoint@v1.
        // Must preserve protocol (2, 5) from commit 2, not regress to (1, 2) from checkpoint@v1.
        let updated = Snapshot::builder_from(snapshot_v3).build(ctx.engine.as_ref())?;
        assert_eq!(updated.version(), 4);
        assert_eq!(updated.log_segment.checkpoint_version, Some(1));

        // Critical: protocol must still be (2, 5) from commit 2, not (1, 2) from ckpt@v1.
        assert_eq!(
            updated
                .table_configuration()
                .protocol()
                .min_reader_version(),
            2
        );
        assert_eq!(
            updated
                .table_configuration()
                .protocol()
                .min_writer_version(),
            5
        );

        // Cross-check against a fresh build.
        let fresh = Snapshot::builder_for(ctx.url.as_str()).build(ctx.engine.as_ref())?;
        compare_snapshots(&updated, &fresh);

        Ok(())
    }

    // interesting cases for testing Snapshot::new_from:
    // 1. new version < existing version
    // 2. new version == existing version
    // 3. new version > existing version AND
    //   a. log segment hasn't changed
    //   b. log segment for old..=new version has a checkpoint (with new protocol/metadata)
    //   b. log segment for old..=new version has no checkpoint
    //     i. commits have (new protocol, new metadata)
    //     ii. commits have (new protocol, no metadata)
    //     iii. commits have (no protocol, new metadata)
    //     iv. commits have (no protocol, no metadata)
    #[tokio::test]
    async fn test_snapshot_new_from() -> Result<()> {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let url = url::Url::from_directory_path(path).unwrap();

        let engine = SyncEngine::new();
        let old_snapshot = Snapshot::builder_for(url.clone())
            .at_version(1)
            .build(&engine)
            .unwrap();
        // 1. new version < existing version: error
        let snapshot_res = Snapshot::builder_from(old_snapshot.clone())
            .at_version(0)
            .build(&engine);
        assert!(matches!(
            snapshot_res,
            Err(Error::Kernel(KernelError::Generic(msg)))
                if msg == "Requested snapshot version 0 is older than snapshot hint version 1"
        ));

        // 2. new version == existing version
        let snapshot = Snapshot::builder_from(old_snapshot.clone())
            .at_version(1)
            .build(&engine)
            .unwrap();
        let expected = old_snapshot.clone();
        assert_eq!(snapshot, expected);

        // tests Snapshot::new_from by:
        // 1. creating a snapshot with new API for commits 0..=2 (based on old snapshot at 0)
        // 2. comparing with a snapshot created directly at version 2
        //
        // the commits tested are:
        // - commit 0 -> base snapshot at this version
        // - commit 1 -> final snapshots at this version
        //
        // in each test we will modify versions 1 and 2 to test different scenarios
        fn test_new_from(store: Arc<InMemory>) -> Result<()> {
            let table_root = "memory:///";
            let engine = SyncEngine::new_with_store(store);
            let base_snapshot = Snapshot::builder_for(table_root)
                .at_version(0)
                .build(&engine)?;
            let snapshot = Snapshot::builder_from(base_snapshot.clone())
                .at_version(1)
                .build(&engine)?;
            let expected = Snapshot::builder_for(table_root)
                .at_version(1)
                .build(&engine)?;
            assert_eq!(snapshot, expected);
            Ok(())
        }

        // for (3) we will just engineer custom log files
        let store = Arc::new(InMemory::new());
        // everything will have a starting 0 commit with commitInfo, protocol, metadata
        let commit0 = vec![
            json!({
                "commitInfo": {
                    "timestamp": 1587968586154i64,
                    "operation": "WRITE",
                    "operationParameters": {"mode":"ErrorIfExists","partitionBy":"[]"},
                    "isBlindAppend":true
                }
            }),
            json!({
                "protocol": {
                    "minReaderVersion": 1,
                    "minWriterVersion": 2
                }
            }),
            json!({
                "metaData": {
                    "id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
                    "format": {
                        "provider": "parquet",
                        "options": {}
                    },
                    "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}",
                    "partitionColumns": [],
                    "configuration": {},
                    "createdTime": 1587968585495i64
                }
            }),
        ];
        let table_root = "memory:///";
        commit(table_root, store.as_ref(), 0, commit0.clone()).await;
        // 3. new version > existing version
        // a. no new log segment
        let engine = SyncEngine::new_with_store(Arc::new(store.fork()));
        let base_snapshot = Snapshot::builder_for(table_root)
            .at_version(0)
            .build(&engine)?;
        let snapshot = Snapshot::builder_from(base_snapshot.clone()).build(&engine)?;
        let expected = Snapshot::builder_for(table_root)
            .at_version(0)
            .build(&engine)?;
        assert_eq!(snapshot, expected);
        // version exceeds latest version of the table = err
        assert!(matches!(
            Snapshot::builder_from(base_snapshot.clone())
                .at_version(1)
                .build(&engine),
            Err(Error::Kernel(KernelError::MissingVersion(1)))
        ));

        // b. log segment for old..=new version has a checkpoint (with new protocol/metadata)
        let store_3a = store.fork();
        let mut checkpoint1 = commit0.clone();
        commit(table_root, &store_3a, 1, commit0.clone()).await;
        checkpoint1[1] = json!({
            "protocol": {
                "minReaderVersion": 2,
                "minWriterVersion": 5
            }
        });
        checkpoint1[2]["partitionColumns"] =
            serde_json::to_value(["some_partition_column"]).map_err(KernelError::from)?;

        let handler = engine.json_handler();
        let json_strings: StringArray = checkpoint1
            .into_iter()
            .map(|json| json.to_string())
            .collect::<Vec<_>>()
            .into();
        let parsed = handler
            .parse_json(
                string_array_to_engine_data(json_strings),
                crate::actions::get_commit_schema().clone(),
            )
            .unwrap();
        let checkpoint = ArrowEngineData::try_from_engine_data(parsed).unwrap();
        let checkpoint: RecordBatch = checkpoint.into();

        // Write the record batch to a Parquet file
        let mut buffer = vec![];
        let mut writer = ArrowWriter::try_new(&mut buffer, checkpoint.schema(), None)
            .map_err(KernelError::from)?;
        writer.write(&checkpoint).map_err(KernelError::from)?;
        writer.close().map_err(KernelError::from)?;

        store_3a
            .put(
                &delta_path_for_version(1, "checkpoint.parquet"),
                buffer.into(),
            )
            .await
            .unwrap();
        test_new_from(store_3a.into())?;

        // c. log segment for old..=new version has no checkpoint
        // i. commits have (new protocol, new metadata)
        let store_3c_i = Arc::new(store.fork());
        let mut commit1 = commit0.clone();
        commit1[1] = json!({
            "protocol": {
                "minReaderVersion": 2,
                "minWriterVersion": 5
            }
        });
        commit1[2]["partitionColumns"] =
            serde_json::to_value(["some_partition_column"]).map_err(KernelError::from)?;
        commit(table_root, store_3c_i.as_ref(), 1, commit1).await;
        test_new_from(store_3c_i.clone())?;

        // new commits AND request version > end of log
        let engine = SyncEngine::new_with_store(store_3c_i);
        let base_snapshot = Snapshot::builder_for(table_root)
            .at_version(0)
            .build(&engine)?;
        assert!(matches!(
            Snapshot::builder_from(base_snapshot.clone())
                .at_version(4)
                .build(&engine),
            Err(Error::Kernel(KernelError::MissingVersion(2)))
        ));

        // ii. commits have (new protocol, no metadata)
        let store_3c_ii = store.fork();
        let mut commit1 = commit0.clone();
        commit1[1] = json!({
            "protocol": {
                "minReaderVersion": 2,
                "minWriterVersion": 5
            }
        });
        commit1.remove(2); // remove metadata
        commit(table_root, &store_3c_ii, 1, commit1).await;
        test_new_from(store_3c_ii.into())?;

        // iii. commits have (no protocol, new metadata)
        let store_3c_iii = store.fork();
        let mut commit1 = commit0.clone();
        commit1[2]["partitionColumns"] =
            serde_json::to_value(["some_partition_column"]).map_err(KernelError::from)?;
        commit1.remove(1); // remove protocol
        commit(table_root, &store_3c_iii, 1, commit1).await;
        test_new_from(store_3c_iii.into())?;

        // iv. commits have (no protocol, no metadata)
        let store_3c_iv = store.fork();
        let commit1 = vec![commit0[0].clone()];
        commit(table_root, &store_3c_iv, 1, commit1).await;
        test_new_from(store_3c_iv.into())?;

        Ok(())
    }

    // ============================================================================
    // Tests: stale-CRC resolution on the incremental path
    // ============================================================================

    // `resolve_crc_file` when the new listing discovers a checkpoint *at or below* the existing
    // snapshot version must correctly decide which CRC file the combined segment carries on disk.
    // Each case below sets up commits 0-3, writes an existing CRC, builds snapshot_v3, writes
    // a checkpoint, optionally writes a new CRC, then runs the incremental update and checks
    // the segment's `latest_crc_file`. (The checkpoint-*ahead* path is covered separately by
    // `test_incremental_snapshot_multi_hop_replay_then_rebuild_drops_stale_crc`.)
    //
    // The update lands at the same version (v3), so the existing snapshot's in-memory crc@v3
    // always carries forward; only the on-disk `latest_crc_file` differs per case.
    //
    // Cases:
    //   keep_existing:    existing crc@v2 stays when new ckpt@v1 is below it (invariant OK)
    //                     and no newer CRC was listed; segment carries crc@v2.
    //   refresh_to_newer: existing crc@v2 is superseded by a newly-listed crc@v3.
    //   crc_equals_ckpt:  existing crc@v2 and new ckpt@v2 sit at the same version; sanity
    //                     coverage for the invariant boundary `crc.version >= ckpt.version`.
    //   drop_below_ckpt:  existing crc@v1 would violate the LogSegmentFiles invariant with
    //                     new ckpt@v2 (1 < 2), so it is filtered out; segment has no CRC file.
    #[rstest]
    #[case::keep_existing(2, 1, None, Some(2))]
    #[case::refresh_to_newer(2, 1, Some(3), Some(3))]
    #[case::crc_equals_ckpt(2, 2, None, Some(2))]
    #[case::drop_below_ckpt(1, 2, None, None)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_snapshot_crc_resolution_when_checkpoint_at_or_below_snapshot(
        #[case] existing_crc_v: u64,
        #[case] new_ckpt_v: u64,
        #[case] newly_listed_crc_v: Option<u64>,
        #[case] expected_crc_file_v: Option<u64>,
    ) -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 4).await?;

        ctx.store
            .put(
                &delta_path_for_version(existing_crc_v, "crc"),
                make_test_crc_json(300, 3).to_string().into(),
            )
            .await
            .map_err(KernelError::from)?;

        let snapshot_v3 = Snapshot::builder_for(ctx.url.as_str())
            .at_version(3)
            .with_incremental_crc_replay(IncrementalReplay::Unlimited)
            .build(ctx.engine.as_ref())?;
        // A fresh build advances the stale CRC via reverse-replay to a CRC at v3 (file stats
        // Indeterminate, since these synthetic commits carry no commitInfo). The segment's
        // latest CRC file still points at the on-disk CRC version.
        assert_eq!(snapshot_v3.crc_at_version().map(|c| c.version), Some(3));
        assert_eq!(
            snapshot_v3
                .log_segment
                .listed
                .latest_crc_file
                .as_ref()
                .map(|f| f.version),
            Some(existing_crc_v)
        );

        // Write the new checkpoint, then optionally plant a newer CRC at `newly_listed_crc_v`.
        Snapshot::builder_for(ctx.url.as_str())
            .at_version(new_ckpt_v)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;
        if let Some(v) = newly_listed_crc_v {
            ctx.store
                .put(
                    &delta_path_for_version(v, "crc"),
                    make_test_crc_json(400, 4).to_string().into(),
                )
                .await
                .map_err(KernelError::from)?;
        }

        let updated = Snapshot::builder_from(snapshot_v3).build(ctx.engine.as_ref())?;

        // Observable equivalence: incremental update matches a fresh rebuild, including
        // `log_segment.listed.latest_crc_file` (so a filter-bypass regression is caught by
        // `compare_snapshots`, not just by the explicit CRC assertions below).
        let fresh = Snapshot::builder_for(ctx.url.as_str()).build(ctx.engine.as_ref())?;
        compare_snapshots(&updated, &fresh);
        assert_eq!(updated.version(), 3);
        assert_eq!(updated.log_segment.checkpoint_version, Some(new_ckpt_v));
        assert_eq!(
            updated
                .log_segment
                .listed
                .latest_crc_file
                .as_ref()
                .map(|f| f.version),
            expected_crc_file_v
        );
        assert_eq!(updated.crc_at_version().map(|c| c.version), Some(3));

        Ok(())
    }

    #[rstest]
    #[case::disabled(IncrementalReplay::Disabled, None)]
    #[case::unlimited(IncrementalReplay::Unlimited, Some(5))]
    #[case::budget_exact(IncrementalReplay::UpToCommits(2), Some(5))]
    #[case::budget_more_than_enough(IncrementalReplay::UpToCommits(5), Some(5))]
    #[case::budget_too_small(IncrementalReplay::UpToCommits(1), None)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_update_advances_in_memory_crc_within_budget(
        #[case] mode: IncrementalReplay,
        #[case] expected_crc_v: Option<u64>,
        #[values(false, true)] skip_new_checkpoints: bool,
    ) -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 6).await?;
        ctx.store
            .put(
                &delta_path_for_version(1, "crc"),
                make_test_crc_json(200, 2).to_string().into(),
            )
            .await
            .map_err(KernelError::from)?;

        let snapshot_a = Snapshot::builder_for(ctx.url.as_str())
            .at_version(3)
            .with_incremental_crc_replay(IncrementalReplay::Unlimited)
            .build(ctx.engine.as_ref())?;
        assert_eq!(snapshot_a.crc_at_version().map(|c| c.version), Some(3));

        // Advance with each CRC budget under both checkpoint-listing policies.
        let builder = Snapshot::builder_from(snapshot_a).with_incremental_crc_replay(mode);
        let builder = if skip_new_checkpoints {
            builder.skip_new_checkpoints()
        } else {
            builder
        };
        let updated = builder.build(ctx.engine.as_ref())?;

        // Checkpoint retention must not change whether the configured CRC budget can advance.
        assert_eq!(updated.version(), 5);
        assert_eq!(updated.crc_at_version().map(|c| c.version), expected_crc_v);
        assert_eq!(
            updated
                .log_segment
                .listed
                .latest_crc_file
                .as_ref()
                .map(|f| f.version),
            Some(1)
        );

        Ok(())
    }

    // Stronger regression for the `resolve_crc_file` invariant filter: set up a metadata change
    // at the checkpoint version so that a stale inherited CRC would produce wrong
    // Metadata, not just wrong bookkeeping. Without the filter, the incremental update
    // would inherit the below-checkpoint CRC and return Metadata from commit 0; the fresh
    // rebuild would return Metadata from commit 2. `compare_snapshots` catches that on
    // `table_configuration`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_snapshot_drops_stale_crc_preserves_correct_metadata() -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        let table_root = ctx.url.as_str();

        // commit 0: initial P&M with empty configuration.
        commit(
            table_root,
            &ctx.store,
            0,
            vec![
                protocol_action(1, 2),
                metadata_action(json!({})),
                add_action("f0.parquet"),
            ],
        )
        .await;
        // commit 1: data-only add.
        commit(table_root, &ctx.store, 1, vec![add_action("f1.parquet")]).await;
        // commit 2: metadata change (new configuration property). A stale CRC@v1 would miss
        // this.
        commit(
            table_root,
            &ctx.store,
            2,
            vec![
                metadata_action(json!({"delta.myKey": "myValue"})),
                add_action("f2.parquet"),
            ],
        )
        .await;
        // commit 3: data-only add.
        commit(table_root, &ctx.store, 3, vec![add_action("f3.parquet")]).await;

        // CRC@v1 captures the BEFORE metadata (no "delta.myKey" property). This is the
        // stale CRC we expect the filter to reject.
        ctx.store
            .put(
                &delta_path_for_version(1, "crc"),
                make_test_crc_json(200, 2).to_string().into(),
            )
            .await
            .map_err(KernelError::from)?;

        let snapshot_v3 = Snapshot::builder_for(table_root)
            .at_version(3)
            .build(ctx.engine.as_ref())?;
        // snapshot_v3 was built via log replay, which correctly picks up the v2 metadata
        // change (pruned replay over commits after CRC@v1 finds the new metaData action).
        assert_eq!(
            snapshot_v3
                .table_properties()
                .unknown_properties
                .get("delta.myKey"),
            Some(&"myValue".to_string())
        );

        // Write checkpoint@v2, incorporating the new metadata.
        Snapshot::builder_for(table_root)
            .at_version(2)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;

        // Incremental update. With the filter: CRC@v1 dropped, log replay via checkpoint@v2
        // returns the correct new metadata. Without the filter: the inherited CRC@v1 returns
        // its stale (empty) configuration, and compare_snapshots fails on table_configuration.
        let updated = Snapshot::builder_from(snapshot_v3).build(ctx.engine.as_ref())?;
        let fresh = Snapshot::builder_for(table_root).build(ctx.engine.as_ref())?;
        compare_snapshots(&updated, &fresh);

        // Observable contract: the user-visible metadata reflects the v2 change, not the
        // v0 baseline captured by the stale CRC.
        assert_eq!(
            updated
                .table_properties()
                .unknown_properties
                .get("delta.myKey"),
            Some(&"myValue".to_string())
        );

        Ok(())
    }

    // Setup: commits 0-3 with a metadata change at commit 2; stale CRC@v1 captures the
    // pre-change P&M; snapshot_v3 picks up the v2 metadata via log replay. A new
    // checkpoint@v1 is then written (at or below snapshot_v3, so the update takes the
    // P+M-replay path). The pruned replay on commits > v3 is empty, so without the skip
    // it would fall back to CRC@v1 and regress to the pre-v2 configuration.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_snapshot_preserves_metadata_when_below_checkpoint_crc_is_stale()
    -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        let table_root = ctx.url.as_str();

        // commit 0: initial P&M with empty configuration.
        commit(
            table_root,
            &ctx.store,
            0,
            vec![
                protocol_action(1, 2),
                metadata_action(json!({})),
                add_action("f0.parquet"),
            ],
        )
        .await;
        // commit 1: data-only add.
        commit(table_root, &ctx.store, 1, vec![add_action("f1.parquet")]).await;
        // commit 2: metadata change (new configuration property).
        commit(
            table_root,
            &ctx.store,
            2,
            vec![
                metadata_action(json!({"delta.myKey": "myValue"})),
                add_action("f2.parquet"),
            ],
        )
        .await;
        // commit 3: data-only add.
        commit(table_root, &ctx.store, 3, vec![add_action("f3.parquet")]).await;

        // CRC@v1 captures pre-v2 metadata (empty configuration); "stale" relative to the
        // existing snapshot's v2-derived P&M.
        ctx.store
            .put(
                &delta_path_for_version(1, "crc"),
                make_test_crc_json(200, 2).to_string().into(),
            )
            .await
            .map_err(KernelError::from)?;

        let snapshot_v3 = Snapshot::builder_for(table_root)
            .at_version(3)
            .build(ctx.engine.as_ref())?;
        // Log replay picks up v2's metadata change despite CRC@v1's stale snapshot.
        assert_eq!(
            snapshot_v3
                .table_properties()
                .unknown_properties
                .get("delta.myKey"),
            Some(&"myValue".to_string())
        );

        // Write checkpoint@v1 (at or below snapshot_v3, so incremental update takes the
        // P+M-replay path instead of a full rebuild).
        Snapshot::builder_for(table_root)
            .at_version(1)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;

        // Incremental update. The pruned replay on commits > 3 is empty. With the stale-
        // CRC skip, the replay returns (None, None) and `TableConfiguration::try_new_from`
        // preserves existing P&M. Without the skip, the inherited CRC@v1 would load its stale
        // metadata and overwrite the existing (correct) v2 configuration.
        let updated = Snapshot::builder_from(snapshot_v3).build(ctx.engine.as_ref())?;
        let fresh = Snapshot::builder_for(table_root).build(ctx.engine.as_ref())?;
        compare_snapshots(&updated, &fresh);

        // Observable contract: v2 metadata preserved.
        assert_eq!(
            updated
                .table_properties()
                .unknown_properties
                .get("delta.myKey"),
            Some(&"myValue".to_string())
        );

        Ok(())
    }

    // Multi-hop: v0 -> v5 (incremental P+M replay) -> v10 (checkpoint-ahead full rebuild).
    // Verifies that a CRC carried through the v5 hop is dropped when the new checkpoint
    // invalidates it, so the rebuilt v10 snapshot has no CRC.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_snapshot_multi_hop_replay_then_rebuild_drops_stale_crc() -> Result<()>
    {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 11).await?;

        // CRC at v5 with matching P&M; it is well above any checkpoint (none exists yet),
        // so every hop inherits it.
        ctx.store
            .put(
                &delta_path_for_version(5, "crc"),
                make_test_crc_json(600, 6).to_string().into(),
            )
            .await
            .map_err(KernelError::from)?;

        // Hop 1: snapshot at v0.
        let snapshot_v0 = Snapshot::builder_for(ctx.url.as_str())
            .at_version(0)
            .build(ctx.engine.as_ref())?;
        assert!(snapshot_v0.crc_at_version().is_none());

        // Hop 2: incremental v0 -> v5 (new commits, no checkpoint -> P+M replay). This picks up
        // CRC@v5 from the listing, which is at the snapshot version.
        let snapshot_v5 = Snapshot::builder_from(snapshot_v0)
            .at_version(5)
            .build(ctx.engine.as_ref())?;
        assert_eq!(snapshot_v5.log_segment.checkpoint_version, None);
        assert_eq!(snapshot_v5.crc_at_version().map(|c| c.version), Some(5));

        // Write checkpoint at v7.
        Snapshot::builder_for(ctx.url.as_str())
            .at_version(7)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;

        // Hop 3: incremental v5 -> v10 (discovers a new checkpoint@v7 ahead of the
        // existing snapshot version, triggering full rebuild). CRC@v5 is below the new
        // checkpoint (5 < 7) so the filter drops it, and the rebuilt snapshot has no CRC.
        let snapshot_v10 = Snapshot::builder_from(snapshot_v5).build(ctx.engine.as_ref())?;
        let fresh_v10 = Snapshot::builder_for(ctx.url.as_str()).build(ctx.engine.as_ref())?;
        compare_snapshots(&snapshot_v10, &fresh_v10);
        assert_eq!(snapshot_v10.version(), 10);
        assert_eq!(snapshot_v10.log_segment.checkpoint_version, Some(7));
        assert!(snapshot_v10.crc_at_version().is_none());

        Ok(())
    }

    // test new CRC in new log segment (old log segment has old CRC)
    #[tokio::test]
    async fn test_snapshot_new_from_crc() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let table_root = "memory:///";
        let engine = SyncEngine::new_with_store(store.clone());
        let protocol = |reader_version, writer_version| {
            json!({
                "protocol": {
                    "minReaderVersion": reader_version,
                    "minWriterVersion": writer_version
                }
            })
        };
        let metadata = json!({
            "metaData": {
                "id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
                "format": {
                    "provider": "parquet",
                    "options": {}
                },
                "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}",
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 1587968585495i64
            }
        });
        let commit0 = vec![
            json!({
                "commitInfo": {
                    "timestamp": 1587968586154i64,
                    "operation": "WRITE",
                    "operationParameters": {"mode":"ErrorIfExists","partitionBy":"[]"},
                    "isBlindAppend":true
                }
            }),
            protocol(1, 1),
            metadata.clone(),
        ];
        let commit1 = vec![
            json!({
                "commitInfo": {
                    "timestamp": 1587968586154i64,
                    "operation": "WRITE",
                    "operationParameters": {"mode":"ErrorIfExists","partitionBy":"[]"},
                    "isBlindAppend":true
                }
            }),
            protocol(1, 2),
        ];

        // commit 0 and 1 jsons
        commit(table_root, &store, 0, commit0.clone()).await;
        commit(table_root, &store, 1, commit1).await;

        // Test CRC handling during incremental snapshot update (v0 -> v1).
        // The new log listing starts at v1, so the new log segment doesn't find 0.crc.
        // a) Only 0.crc exists: resolve_crc_file falls back to old segment's 0.crc.
        // b) Both 0.crc and 1.crc exist: resolve_crc_file picks up 1.crc.
        let mut crc = make_test_crc_json(100, 1);
        crc["metadata"] = metadata["metaData"].clone();
        crc["protocol"] = protocol(1, 1)["protocol"].clone();

        // put the old crc
        let path = delta_path_for_version(0, "crc");
        store
            .put(&path, crc.to_string().into())
            .await
            .map_err(KernelError::from)?;

        // base snapshot is at version 0
        let base_snapshot = Snapshot::builder_for(table_root)
            .at_version(0)
            .build(&engine)?;

        assert_eq!(
            base_snapshot.crc_at_version().map(|crc| crc.version),
            Some(0)
        );

        // a) only 0.crc exists -- falls back to old segment's 0.crc
        let snapshot = Snapshot::builder_from(base_snapshot.clone())
            .at_version(1)
            .build(&engine)?;
        assert_eq!(
            snapshot
                .log_segment
                .listed
                .latest_crc_file
                .as_ref()
                .unwrap()
                .version,
            0
        );

        // b) both 0.crc and 1.crc exist; resolve_crc_file picks up 1.crc
        let path = delta_path_for_version(1, "crc");
        crc["protocol"] = protocol(1, 2)["protocol"].clone();
        store
            .put(&path, crc.to_string().into())
            .await
            .map_err(KernelError::from)?;
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let snapshot = Snapshot::builder_from(base_snapshot)
            .at_version(1)
            .with_correlation_id("incremental")
            .build(&engine)?;
        let expected = Snapshot::builder_for(table_root)
            .at_version(1)
            .with_correlation_id("fresh")
            .build(&engine)?;
        let events = reporter.events();
        for request in ["incremental", "fresh"] {
            let build = events
                .iter()
                .find_map(|event| match event {
                    MetricEvent::SnapshotBuildSuccess(build)
                        if build.ctx.correlation_id.as_deref() == Some(request) =>
                    {
                        Some(build)
                    }
                    _ => None,
                })
                .expect("snapshot build metric with caller correlation ID");
            assert!(events.iter().any(|event| matches!(
                event,
                MetricEvent::CrcReadSuccess(crc)
                    if crc.ctx.operation_id == build.ctx.operation_id && crc.ctx.correlation_id == build.ctx.correlation_id
            )), "CRC read must have the build's IDs: {events:?}");
        }
        assert_eq!(snapshot, expected);
        assert_eq!(
            snapshot
                .log_segment
                .listed
                .latest_crc_file
                .as_ref()
                .unwrap()
                .version,
            1
        );

        Ok(())
    }

    // ============================================================================
    // Tests: compaction-file handling on the incremental path
    // ============================================================================

    /// The incremental snapshot path (`try_new_from_impl`) re-lists files from the checkpoint
    /// version onwards. We must ensure that it deduplicates compaction files, since producing
    /// duplicates violated the sort invariant in LogSegmentFilesBuilder::build().
    #[tokio::test]
    async fn test_incremental_snapshot_with_compaction_files() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let table_root = "memory:///";
        let engine = SyncEngine::new_with_store(store.clone());

        // Create commits 0-3 and compaction files (1,1) and (1,2)
        setup_test_table_with_commits(table_root, &store, 3).await?;
        write_compaction_file(&store, 1, 1).await?;
        write_compaction_file(&store, 1, 2).await?;

        // Build snapshot at v2 (includes both compaction files)
        let snapshot_v2 = Snapshot::builder_for(table_root)
            .at_version(2)
            .build(&engine)?;
        assert_eq!(
            snapshot_v2
                .log_segment
                .listed
                .ascending_compaction_files
                .len(),
            2
        );

        // Add commit 3
        commit(
            table_root,
            &store,
            3,
            vec![json!({"add": {"path": "file4.parquet", "partitionValues": {}, "size": 400, "modificationTime": 4000, "dataChange": true}})],
        )
        .await;

        // Build v3 incrementally - before the fix, this panicked due to duplicate compaction files
        let snapshot_v3 = Snapshot::builder_from(snapshot_v2)
            .at_version(3)
            .build(&engine)?;

        assert_eq!(snapshot_v3.version(), 3);
        assert_eq!(
            snapshot_v3
                .log_segment
                .listed
                .ascending_compaction_files
                .len(),
            2
        );

        Ok(())
    }

    /// This test documents a limitation: When deduplicating compactions, the deduplication logic
    /// only checks the start version (lo), not the hi version. So a new compaction file (1,3)
    /// added after building the base snapshot at v2 gets filtered out because its start version
    /// (1) <= existing_snapshot_version (2).
    #[tokio::test]
    async fn test_incremental_snapshot_with_new_compaction_files() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let table_root = "memory:///";
        let engine = SyncEngine::new_with_store(store.clone());

        // Create commits 0-3 and compaction files (1,2) and (2,2)
        setup_test_table_with_commits(table_root, &store, 4).await?;
        write_compaction_file(&store, 1, 2).await?;
        write_compaction_file(&store, 2, 2).await?;

        // Build snapshot at v2
        let snapshot_v2 = Snapshot::builder_for(table_root)
            .at_version(2)
            .build(&engine)?;
        assert_eq!(
            snapshot_v2
                .log_segment
                .listed
                .ascending_compaction_files
                .len(),
            2
        );

        // Add new compaction file (1,3) after building the base snapshot
        write_compaction_file(&store, 1, 3).await?;

        // Build v3 incrementally - the new (1,3) file gets filtered out because
        // the deduplication only looks at start version: 1 <= existing_snapshot_version (2)
        let snapshot_v3 = Snapshot::builder_from(snapshot_v2)
            .at_version(3)
            .build(&engine)?;

        assert_eq!(snapshot_v3.version(), 3);
        assert_eq!(
            snapshot_v3
                .log_segment
                .listed
                .ascending_compaction_files
                .len(),
            2
        );

        // Verify we still have the original (1,2) and (2,2) files
        let versions_and_his: Vec<_> = snapshot_v3
            .log_segment
            .listed
            .ascending_compaction_files
            .iter()
            .map(|p| match p.file_type {
                LogPathFileType::CompactedCommit { hi } => (p.version, hi),
                _ => panic!("Expected CompactedCommit"),
            })
            .collect();
        assert_eq!(versions_and_his, vec![(1, 2), (2, 2)]);

        Ok(())
    }

    // ============================================================================
    // ProtocolMetadataLoad source classification
    // ============================================================================

    /// Return a clone of the one event `extract` matches, asserting exactly one matches.
    fn single_event<T: Clone>(
        events: &[MetricEvent],
        extract: impl Fn(&MetricEvent) -> Option<&T>,
    ) -> T {
        let mut it = events.iter().filter_map(&extract);
        let found = it.next().expect("expected an event of this type");
        assert!(it.next().is_none(), "expected exactly one matching event");
        found.clone()
    }

    fn protocol_metadata_load(events: &[MetricEvent]) -> ProtocolMetadataLoadSuccess {
        single_event(events, |e| match e {
            MetricEvent::ProtocolMetadataLoadSuccess(s) => Some(s),
            _ => None,
        })
    }

    fn log_segment_load(events: &[MetricEvent]) -> LogSegmentLoadSuccess {
        single_event(events, |e| match e {
            MetricEvent::LogSegmentLoadSuccess(s) => Some(s),
            _ => None,
        })
    }

    #[rstest]
    #[case::no_crc(None, IncrementalReplay::Disabled, ProtocolMetadataSource::FullReplay)]
    #[case::crc_at_target(
        Some(3),
        IncrementalReplay::Disabled,
        ProtocolMetadataSource::CrcAtTarget
    )]
    #[case::stale_crc_advanced(
        Some(1),
        IncrementalReplay::Unlimited,
        ProtocolMetadataSource::CrcAdvancedByReplay
    )]
    #[case::stale_crc_seeds_replay(
        Some(1),
        IncrementalReplay::Disabled,
        ProtocolMetadataSource::CrcSeededPmOnlyReplay
    )]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_fresh_build_classifies_protocol_metadata_source(
        #[case] planted_crc_version: Option<u64>,
        #[case] mode: IncrementalReplay,
        #[case] expected_source: ProtocolMetadataSource,
    ) -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 4).await?;
        if let Some(v) = planted_crc_version {
            ctx.store
                .put(
                    &delta_path_for_version(v, "crc"),
                    make_test_crc_json(200, 2).to_string().into(),
                )
                .await
                .map_err(KernelError::from)?;
        }

        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        let corr = "req-abc";
        let _snapshot = Snapshot::builder_for(ctx.url.as_str())
            .at_version(3)
            .with_incremental_crc_replay(mode)
            .with_correlation_id(corr)
            .build(ctx.engine.as_ref())?;

        let events = reporter.events();
        let pm = protocol_metadata_load(&events);
        assert_eq!(pm.source, expected_source);
        assert_eq!(pm.load_type, LogSegmentLoadType::Full);

        let seg = log_segment_load(&events);
        assert_eq!(seg.load_type, LogSegmentLoadType::Full);
        // The v0-v3 table has 4 commits, no checkpoint or compaction.
        assert_eq!(seg.num_commit_files, 4);
        assert_eq!(seg.num_checkpoint_files, 0);
        assert_eq!(seg.num_compaction_files, 0);
        // No CRC decodes to None; a CRC planted at version v is `3 - v` versions behind the
        // loaded version 3.
        assert_eq!(seg.crc_versions_behind, planted_crc_version.map(|v| 3 - v));

        // The operation_id and correlation_id survive the emit->decode round-trip and one
        // operation_id joins both events.
        assert_eq!(seg.ctx.correlation_id.as_deref(), Some(corr));
        assert_ne!(seg.ctx.operation_id, MetricId::nil());
        assert_eq!(seg.ctx.operation_id, pm.ctx.operation_id);

        // The CRC-advance replay cost is folded into the P&M duration on the advanced case.
        if expected_source == ProtocolMetadataSource::CrcAdvancedByReplay {
            assert!(pm.duration > std::time::Duration::ZERO);
        }
        Ok(())
    }

    #[rstest]
    #[case::no_crc(None, IncrementalReplay::Disabled, ProtocolMetadataSource::FullReplay)]
    #[case::crc_at_target(
        Some(5),
        IncrementalReplay::Disabled,
        ProtocolMetadataSource::CrcAtTarget
    )]
    #[case::stale_crc_advanced(
        Some(1),
        IncrementalReplay::Unlimited,
        ProtocolMetadataSource::CrcAdvancedByReplay
    )]
    // A CRC newer than the existing snapshot (v3) but below the target (v5), with advance
    // disabled, seeds a pruned replay rather than being used at target or advanced.
    #[case::stale_crc_seeds_replay(
        Some(4),
        IncrementalReplay::Disabled,
        ProtocolMetadataSource::CrcSeededPmOnlyReplay
    )]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_build_classifies_protocol_metadata_source(
        #[case] planted_crc_version: Option<u64>,
        #[case] mode: IncrementalReplay,
        #[case] expected_source: ProtocolMetadataSource,
    ) -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 6).await?;
        let base = Snapshot::builder_for(ctx.url.as_str())
            .at_version(3)
            .build(ctx.engine.as_ref())?;
        if let Some(v) = planted_crc_version {
            ctx.store
                .put(
                    &delta_path_for_version(v, "crc"),
                    make_test_crc_json(200, 2).to_string().into(),
                )
                .await
                .map_err(KernelError::from)?;
        }

        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        let updated = Snapshot::builder_from(base)
            .at_version(5)
            .with_incremental_crc_replay(mode)
            .build(ctx.engine.as_ref())?;
        assert_eq!(updated.version(), 5);

        let events = reporter.events();
        let pm = protocol_metadata_load(&events);
        assert_eq!(pm.source, expected_source);
        assert_eq!(pm.load_type, LogSegmentLoadType::Incremental);
        let seg = log_segment_load(&events);
        assert_eq!(seg.load_type, LogSegmentLoadType::Incremental);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_build_no_pm_change_classifies_full_replay() -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 4).await?;

        let base = Snapshot::builder_for(ctx.url.as_str())
            .at_version(1)
            .build(ctx.engine.as_ref())?;

        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        let updated = Snapshot::builder_from(base).build(ctx.engine.as_ref())?;
        assert_eq!(updated.version(), 3);

        // No P&M change in the new commits, no newer CRC: the replay finds nothing above the
        // existing snapshot, so the source is the not-CRC-rooted `FullReplay`.
        let pm = protocol_metadata_load(&reporter.events());
        assert_eq!(pm.source, ProtocolMetadataSource::FullReplay);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_fresh_build_missing_protocol_metadata_emits_failure() -> KernelResult<()> {
        let ctx = setup_incremental_snapshot_test()?;
        // A commit with only an add action: no protocol or metadata anywhere in the log.
        commit(
            ctx.url.as_str(),
            &ctx.store,
            0,
            vec![add_action("f0.parquet")],
        )
        .await;

        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        let result = Snapshot::builder_for(ctx.url.as_str()).build(ctx.engine.as_ref());
        assert!(result.is_err());

        let events = reporter.events();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, MetricEvent::ProtocolMetadataLoadFailure(_)))
                .count(),
            1,
            "expected exactly one ProtocolMetadataLoadFailure"
        );
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, MetricEvent::ProtocolMetadataLoadSuccess(_))),
            "no success event should fire on the failure path"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_build_replay_error_emits_failure() -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 6).await?;
        let base = Snapshot::builder_for(ctx.url.as_str())
            .at_version(3)
            .build(ctx.engine.as_ref())?;

        // Corrupt a commit above the base so the incremental P&M replay of `(3, 5]` errors.
        ctx.store
            .put(&delta_path_for_version(4, "json"), "{ not json".into())
            .await
            .map_err(KernelError::from)?;

        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        let result = Snapshot::builder_from(base)
            .at_version(5)
            .build(ctx.engine.as_ref());
        assert!(result.is_err());

        let events = reporter.events();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, MetricEvent::ProtocolMetadataLoadFailure(_)))
                .count(),
            1,
            "expected exactly one ProtocolMetadataLoadFailure"
        );
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, MetricEvent::ProtocolMetadataLoadSuccess(_))),
            "no success event should fire on the failure path"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_version_regression_emits_log_segment_load_failure() -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 6).await?; // v0..=v5
        let base = Snapshot::builder_for(ctx.url.as_str())
            .at_version(5)
            .build(ctx.engine.as_ref())?;

        // Simulate commits incorrectly deleted from the log: re-listing now tops out below v5, so
        // the new segment's end version is older than the base and the regression branch fires.
        ctx.store
            .delete(&delta_path_for_version(5, "json"))
            .await
            .map_err(KernelError::from)?;
        ctx.store
            .delete(&delta_path_for_version(4, "json"))
            .await
            .map_err(KernelError::from)?;

        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        let result = Snapshot::builder_from(base).build(ctx.engine.as_ref());
        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::InvalidLogSegment(_)))
        ));

        let events = reporter.events();
        let failure = events
            .iter()
            .find_map(|e| match e {
                MetricEvent::LogSegmentLoadFailure(f) => Some(f),
                _ => None,
            })
            .expect("expected a LogSegmentLoadFailure");
        assert_eq!(failure.load_type, LogSegmentLoadType::Incremental);
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, MetricEvent::LogSegmentLoadSuccess(_))),
            "no success event should fire on the failure path"
        );
        Ok(())
    }

    // Case C.1: requesting a version beyond the log errors and emits a LogSegmentLoadFailure,
    // matching the fresh path (which also fails a request for an unavailable version).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_unavailable_version_emits_log_segment_load_failure() -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 3).await?; // v0..=v2
        let base = Snapshot::builder_for(ctx.url.as_str())
            .at_version(2)
            .build(ctx.engine.as_ref())?;

        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        // Request a version beyond the log: the listing above v2 is empty (case C.1).
        let result = Snapshot::builder_from(base)
            .at_version(5)
            .build(ctx.engine.as_ref());
        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::MissingVersion(3)))
        ));

        let events = reporter.events();
        let failure = events
            .iter()
            .find_map(|e| match e {
                MetricEvent::LogSegmentLoadFailure(f) => Some(f),
                _ => None,
            })
            .expect("expected a LogSegmentLoadFailure");
        assert_eq!(failure.load_type, LogSegmentLoadType::Incremental);
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, MetricEvent::LogSegmentLoadSuccess(_))),
            "no success event should fire on the failure path"
        );
        Ok(())
    }

    // Case D.1 (checkpoint strictly ahead of the base) rebuilds via the fresh emitter, but the
    // load was requested incrementally, so both events must still report Incremental.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_incremental_rebuild_reports_incremental_load_type() -> Result<()> {
        let ctx = setup_incremental_snapshot_test()?;
        setup_test_table_with_commits(ctx.url.as_str(), &ctx.store, 4).await?;

        let base = Snapshot::builder_for(ctx.url.as_str())
            .at_version(1)
            .build(ctx.engine.as_ref())?;

        // Checkpoint at v3, strictly ahead of the base at v1: the incremental update takes the
        // Case D.1 rebuild path.
        Snapshot::builder_for(ctx.url.as_str())
            .at_version(3)
            .build(ctx.engine.as_ref())?
            .checkpoint(ctx.engine.as_ref(), None)?;

        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        let updated = Snapshot::builder_from(base).build(ctx.engine.as_ref())?;
        assert_eq!(updated.version(), 3);
        assert_eq!(updated.log_segment.checkpoint_version, Some(3));

        let events = reporter.events();
        assert_eq!(
            log_segment_load(&events).load_type,
            LogSegmentLoadType::Incremental
        );
        assert_eq!(
            protocol_metadata_load(&events).load_type,
            LogSegmentLoadType::Incremental
        );
        Ok(())
    }
}
