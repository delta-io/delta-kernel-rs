//! [`LogSegmentFiles`] is a struct holding the result of listing the delta log. Currently, it
//! exposes four APIs for listing:
//! 1. `list_commits`: Lists all commit files between the provided start and end versions.
//! 2. `list`: Lists all commit and checkpoint files between the provided start and end versions.
//! 3. `list_with_checkpoint_hint`: Lists all commit and checkpoint files after the provided
//!    checkpoint hint.
//! 4. `list_with_backward_checkpoint_scan`: Scans backward from an end version in 1000-version
//!    windows until a complete checkpoint is found or the log is exhausted.
//!
//! After listing, one can leverage the [`LogSegmentFiles`] to construct a [`LogSegment`].
//!
//! [`LogSegment`]: crate::log_segment::LogSegment

use std::collections::HashMap;

use delta_kernel_derive::internal_api;
use itertools::Itertools;
use tracing::{debug, info, instrument, warn};
use url::Url;

#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::{CheckpointAction, LastManifestCommit};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::metrics::{CheckpointHintOutcome, SnapshotLoadMetricContext};
use crate::path::LogPathFileType::*;
use crate::path::{CheckpointInstance, LogPathFileType, ParsedLogPath};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::version_as_i64;
use crate::{KernelError, KernelResult, KernelResultIterator, StorageHandler, Version};

#[cfg(test)]
mod tests;

/// Represents the set of log files found during a listing operation in the Delta log directory.
///
/// - `ascending_commit_files`: All commit and staged commit files found, sorted by version. May
///   contain gaps.
/// - `ascending_compaction_files`: All compaction commit files found, sorted by version.
/// - `checkpoint_parts`: All parts of the most recent complete checkpoint (all same version). Empty
///   if no checkpoint found. A version can hold several complete checkpoints; see
///   [`group_checkpoint_parts`] for which one this is.
/// - `latest_crc_file`: The CRC file with the highest version, only if version >= checkpoint
///   version.
/// - `latest_commit_file`: The commit file with the highest version, or `None` if no commits were
///   found. This field may be present even when `ascending_commit_files` is empty, such as when a
///   checkpoint subsumes all commits. In that case, it is retained because downstream code (e.g.
///   In-Commit Timestamp reading) needs access to the commit file at the snapshot version.
/// - `max_published_version`: The highest published commit file version, or `None` if no published
///   commits were found.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[internal_api]
pub(crate) struct LogSegmentFiles {
    pub ascending_commit_files: Vec<ParsedLogPath>,
    pub ascending_compaction_files: Vec<ParsedLogPath>,
    pub checkpoint_parts: Vec<ParsedLogPath>,
    pub latest_crc_file: Option<ParsedLogPath>,
    pub latest_commit_file: Option<ParsedLogPath>,
    pub max_published_version: Option<Version>,
}

/// The outcome of [`LogSegmentFiles::list_with_checkpoint_hint`].
#[derive(Debug)]
pub(crate) enum HintListing {
    /// The listing, starting from the hint.
    Listed(LastCheckpointHintListing),
    /// The hint is an AMT hint whose manifest commit is after the snapshot and that embeds no
    /// checkpoint action, so nothing supplies the snapshot's base. Holds the listing from the
    /// hinted version, whose newest commit is the snapshot's.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    AmtBaseMissing(LastCheckpointHintListing),
}

/// Returns a lazy iterator of [`ParsedLogPath`]s from the filesystem over versions
/// `[start_version, end_version]`. The iterator handles parsing and filtering out non-listable
/// files (e.g. dot-prefixed files). The version window and the end of the version-named region
/// are encoded as a [`StorageHandler::list_from`] URL range, so directories like
/// `_staged_commits/` and `_sidecars/` are never paged through.
///
/// This is a thin wrapper around [`StorageHandler::list_from`] that provides the standard
/// Delta log file discovery pipeline. Callers are responsible for handling the `log_tail`
/// (catalog-provided commits) and tracking `max_published_version`.
///
/// The storage handler owns cancellation for the underlying listing. This pipeline preserves any
/// cancellation error through its filters.
#[internal_api]
pub(crate) fn list_delta_log_from_storage(
    storage: &dyn StorageHandler,
    log_root: &Url,
    start_version: Version,
    end_version: Version,
) -> KernelResult<impl KernelResultIterator<ParsedLogPath> + use<>> {
    let start_from = log_root.join(&format!("{start_version:020}"))?;
    let end_at = delta_log_listing_end(log_root, end_version)?;
    let files = storage
        .list_from(&start_from, Some(&end_at))?
        .map_ok(ParsedLogPath::new)
        // NOTE: this filters out .crc files etc which start with "." - some engines
        // produce `.something.parquet.crc` corresponding to `something.parquet`. Kernel
        // doesn't care about these files. Critically, note these are _different_ than
        // normal `version.crc` files which are listed + captured normally. Additionally
        // we likely aren't even 'seeing' these files since lexicographically the string
        // "." comes before the string "0".
        .filter_map_ok(|path_opt| path_opt.filter(|p| p.should_list()));
    Ok(files)
}

/// Exclusive listing URL just past the version-named files for `[start_version, end_version]`.
///
/// `Version::MAX` is treated as unbounded: the bound is `':'` (UTF-8 successor of `'9'`), so
/// listing stops after the version-named region without naming protocol directories. A finite
/// `end_version` uses the zero-padded `end_version + 1` path with no extension:
/// `{end:020}.json` sorts before `{end+1:020}`, and `{end+1:020}.json` sorts after it.
fn delta_log_listing_end(log_root: &Url, end_version: Version) -> KernelResult<Url> {
    if end_version == Version::MAX {
        Ok(log_root.join(":")?)
    } else {
        Ok(log_root.join(&format!("{:020}", end_version + 1))?)
    }
}

/// Groups all checkpoint parts according to the checkpoint they belong to.
///
/// Several _complete_ checkpoints can legitimately share a version, say two multi-part checkpoints
/// with different part counts, or two uuid-named ones. Each gets its own [`CheckpointInstance`]
/// key, so the caller can pick a winner deterministically (see
/// `ListingAccumulator::select_checkpoint_for_group`).
///
/// `parts` must arrive in ascending file name order, which log listing provides: a multi-part
/// checkpoint only accumulates while its parts arrive in order.
#[internal_api]
fn group_checkpoint_parts(
    parts: Vec<ParsedLogPath>,
) -> HashMap<CheckpointInstance, Vec<ParsedLogPath>> {
    debug_assert!(
        parts.is_sorted_by_key(|p| &p.filename),
        "checkpoint parts must arrive in ascending file name order"
    );
    let mut checkpoints: HashMap<CheckpointInstance, Vec<ParsedLogPath>> = HashMap::new();
    for part_file in parts {
        match &part_file.file_type {
            // A single-file checkpoint is complete on its own. Keying uuid-named ones on file name
            // keeps two of them at the same version separate.
            ClassicCheckpoint | UuidCheckpoint => {
                if let Some(instance) = CheckpointInstance::of(&part_file) {
                    checkpoints.insert(instance, vec![part_file]);
                }
            }
            MultiPartCheckpoint {
                part_num: 1,
                num_parts,
            } => {
                // Start a new multi-part checkpoint
                checkpoints.insert(
                    CheckpointInstance::MultiPart {
                        num_parts: *num_parts,
                    },
                    vec![part_file],
                );
            }
            MultiPartCheckpoint {
                part_num,
                num_parts,
            } => {
                // Continue a multi-part checkpoint.
                // Checkpoint parts are required to be in-order from log listing to build
                // a multi-part checkpoint
                if let Some(part_files) = checkpoints.get_mut(&CheckpointInstance::MultiPart {
                    num_parts: *num_parts,
                }) && *part_num as usize == 1 + part_files.len()
                {
                    // Safe to append because all previous parts exist
                    part_files.push(part_file);
                }
            }
            Commit | StagedCommit | CompactedCommit { .. } | Crc | Unknown => {}
        }
    }
    checkpoints
}

/// Returns the version of the latest complete checkpoint in `files`, or `None` if no complete
/// checkpoint exists. Skips 0-byte checkpoint files so they don't count toward completeness.
fn find_complete_checkpoint_version(ascending_files: &[ParsedLogPath]) -> Option<Version> {
    ascending_files
        .iter()
        .filter(|f| f.is_checkpoint() && should_process_log_file(f))
        .chunk_by(|f| f.version)
        .into_iter()
        .filter_map(|(version, parts)| {
            let owned: Vec<ParsedLogPath> = parts.cloned().collect();
            group_checkpoint_parts(owned)
                .iter()
                .any(|(instance, part_files)| instance.is_complete(part_files))
                .then_some(version)
        })
        .last()
}

/// Checks that a listing from an AMT checkpoint's version can stand in for a checkpoint file: the
/// checkpoint version must be less than or equal to the version of the manifest commit it was
/// added in, the commits must start no later than the version after the checkpoint, and an
/// `embedded_action` must be at the checkpoint version. The manifest commit must also be listed,
/// unless it is after the snapshot's last version.
///
/// Returns `false` when the manifest commit is after the snapshot's last version and there is no
/// `embedded_action`, so nothing in the listing supplies the snapshot's base.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn validate_amt_listing(
    listed_files: &LogSegmentFiles,
    checkpoint_version: Version,
    manifest_commit_version: Version,
    embedded_action: Option<&CheckpointAction>,
    end_version: Option<Version>,
) -> KernelResult<bool> {
    if manifest_commit_version < checkpoint_version {
        return Err(KernelError::invalid_checkpoint(format!(
            "AMT checkpoint version {checkpoint_version} must be less than or equal to the \
             version of the manifest commit it was added in ({manifest_commit_version})"
        )));
    }
    if let Some(action) = embedded_action
        && action.version() != version_as_i64(checkpoint_version)?
    {
        return Err(KernelError::invalid_checkpoint(format!(
            "_last_checkpoint AMT hint at version {checkpoint_version} embeds a checkpoint action \
             at version {}",
            action.version()
        )));
    }
    let commits = &listed_files.ascending_commit_files;
    let first = commits.first().map(|c| c.version);
    let last = commits.last().map(|c| c.version);
    // Neither listing nor replay catches a gap right after the checkpoint. With no checkpoint
    // file, `LogSegment::try_new` has no checkpoint version to check the first commit against, and
    // it only requires the listed commits to be contiguous with each other. If commits after the
    // checkpoint were deleted but the manifest commit and its successors remain (say checkpoint 5,
    // manifest commit 8, commits 6 and 7 missing), the listing starts at 8, replay takes protocol
    // and metadata from commit 8's checkpoint action, and the snapshot silently drops the file
    // actions in 6 and 7.
    let latest_first_commit = checkpoint_version.saturating_add(1);
    if first.is_none_or(|first| first > latest_first_commit) {
        return Err(KernelError::invalid_checkpoint(format!(
            "AMT checkpoint at version {checkpoint_version} requires commits starting at or \
             before version {latest_first_commit}, but the first listed commit is {first:?}"
        )));
    }
    // A manifest commit after the snapshot's last version is not part of the snapshot. This
    // happens when time traveling before the manifest commit (say checkpoint 5, manifest commit 8,
    // snapshot at 6), or when loading the latest snapshot before the manifest commit is visible in
    // the log (say checkpoint 5, manifest commit 8, newest listed commit 7, as with a not yet
    // backfilled catalog commit). Only an embedded action can then supply the base.
    if end_version
        .or(last)
        .is_some_and(|end| manifest_commit_version > end)
    {
        return Ok(embedded_action.is_some());
    }
    if !commits.iter().any(|c| c.version == manifest_commit_version) {
        return Err(KernelError::invalid_checkpoint(format!(
            "AMT checkpoint at version {checkpoint_version} names manifest commit \
             {manifest_commit_version}, which was not found in the log (listed commits \
             {first:?}..={last:?})"
        )));
    }
    Ok(true)
}

/// Validates a log file's size. Returns `true` to keep the file, `false` to skip it
/// (with a warning already emitted).
///
/// Compaction and checkpoint files are skipped when empty -- they have fallbacks
/// (individual commits, older checkpoints). Commit and CRC files are kept even
/// if empty; the warning ensures the corrupt file is identifiable in logs.
#[internal_api]
pub(crate) fn should_process_log_file(file: &ParsedLogPath) -> bool {
    if file.location.size > 0 {
        return true;
    }
    match file.file_type {
        // Commit files are kept even if 0 bytes -- the downstream JSON handler might
        // error, but the warning here ensures the corrupt file is identifiable in logs.
        // We don't skip commits because they are the source of truth for table state.
        Commit | StagedCommit => {
            warn!(
                "{:?} file is empty (0 bytes): {}",
                file.file_type, file.location.location,
            );
            return true;
        }
        CompactedCommit { .. } => {
            warn!(
                "Skipping empty (0 byte) compacted log file {}, \
                 falling back to individual commits",
                file.location.location,
            );
        }
        ClassicCheckpoint | UuidCheckpoint | MultiPartCheckpoint { .. } => {
            warn!(
                "Skipping empty (0 byte) checkpoint file: {}",
                file.location.location,
            );
        }
        // CRC files are optional and may report size 0 on some platforms.
        // Keep them -- the CRC reader handles empty/invalid content.
        Crc => {
            warn!("CRC file is empty (0 bytes): {}", file.location.location,);
            return true;
        }
        Unknown => return true,
    }
    false
}

/// Files available to build a snapshot after consulting `_last_checkpoint`.
#[derive(Debug)]
pub(crate) struct LastCheckpointHintListing {
    /// Files selected for replay through the target version.
    pub(crate) files: LogSegmentFiles,
    /// Requested bound or the version established by the first listing, even after recovery.
    pub(crate) target_version: Version,
    /// Original hint from an ordinary listing. Recovery discards it even if the same checkpoint
    /// filename reappears.
    pub(crate) retained_hint: Option<LastCheckpointHint>,
}

impl LastCheckpointHintListing {
    /// Resolve an unbounded latest read from original commits or the selected checkpoint.
    fn listed(
        files: LogSegmentFiles,
        end_version: Option<Version>,
        hint: LastCheckpointHint,
    ) -> KernelResult<Self> {
        let target_version = end_version
            .or_else(|| files.latest_snapshot_version())
            .ok_or(KernelError::EmptyLog)?;
        Ok(Self {
            files,
            target_version,
            retained_hint: Some(hint),
        })
    }
}

/// Controls whether listing adopts discovered checkpoints as the replay base.
///
/// See [`crate::snapshot::IncrementalSnapshotBuilder::skip_new_checkpoints`] for why `Ignore` is
/// needed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum CheckpointHandling {
    /// Adopt the latest complete checkpoint and discard the files it covers.
    #[default]
    Adopt,
    /// Recognize complete checkpoints without adopting them, retaining all listed commits.
    Ignore,
}

/// Accumulates and groups log files during listing. Each "group" consists of all files that
/// share the same version number (e.g., commit, checkpoint parts, CRC files).
///
/// We need to group by version because:
/// 1. A version may have multiple checkpoint parts that must be collected before we can determine
///    if the checkpoint is complete
/// 2. If a complete checkpoint exists, we can discard all commits before it
///
/// Groups are flushed (processed) when we encounter a file with a different version or
/// reach EOF, at which point we check for complete checkpoints and update our state.
#[derive(Default)]
struct ListingAccumulator {
    /// The result being built up
    output: LogSegmentFiles,
    /// Checkpoint parts collected at the current version, in listing order.
    pending_checkpoint_parts: Vec<ParsedLogPath>,
    /// End-version bound used in process_file() to filter CompactedCommit files
    end_version: Option<Version>,
    /// The version of the current group being accumulated
    group_version: Option<Version>,
    checkpoint_handling: CheckpointHandling,
}

impl ListingAccumulator {
    fn process_file(&mut self, file: ParsedLogPath) {
        if !should_process_log_file(&file) {
            return;
        }
        match file.file_type {
            Commit | StagedCommit => self.output.ascending_commit_files.push(file),
            CompactedCommit { hi } if self.end_version.is_none_or(|end| hi <= end) => {
                self.output.ascending_compaction_files.push(file);
            }
            CompactedCommit { .. } => (), // Failed the bounds check above
            ClassicCheckpoint | UuidCheckpoint | MultiPartCheckpoint { .. } => {
                self.pending_checkpoint_parts.push(file);
            }
            Crc => {
                self.output.latest_crc_file.replace(file);
            }
            Unknown => {
                // It is possible that there are other files being stashed away into
                // _delta_log/  This is not necessarily forbidden, but something we
                // want to know about in a debugging scenario
                debug!(
                    "Found file {} with unknown file type {:?} at version {}",
                    file.filename, file.file_type, file.version
                );
            }
        }
    }

    /// Called before processing each new file. If `file_version` differs from the current
    /// `group_version`, finalizes the current group by calling `select_checkpoint_for_group`,
    /// then advances `group_version` to the new version. On the first call (when
    /// `group_version` is `None`), simply initializes it.
    fn maybe_flush_and_advance(&mut self, file_version: Version) {
        match self.group_version {
            Some(gv) if file_version != gv => {
                self.select_checkpoint_for_group(gv);
                self.group_version = Some(file_version);
            }
            None => {
                self.group_version = Some(file_version);
            }
            _ => {} // same version, no flush needed
        }
    }

    /// Selects this version's checkpoint. Any of a version's complete checkpoints (see
    /// [`group_checkpoint_parts`]) describes the same table state; the choice must be stable across
    /// processes (matching Delta-Spark), so we take the greatest in [`CheckpointInstance`] order.
    ///
    /// When a complete checkpoint exists we drop the commits/compactions collected so far, keeping
    /// only the latest commit.
    fn select_checkpoint_for_group(&mut self, version: Version) {
        let pending_checkpoint_parts = std::mem::take(&mut self.pending_checkpoint_parts);
        let Some((_, complete_checkpoint)) = group_checkpoint_parts(pending_checkpoint_parts)
            .into_iter()
            .filter(|(instance, part_files)| instance.is_complete(part_files))
            .max_by(|(a, _), (b, _)| a.cmp(b))
        else {
            return;
        };
        if self.checkpoint_handling == CheckpointHandling::Ignore {
            // TODO(#3269): Return `complete_checkpoint` separately so `Snapshot` can
            //              track it outside its active `LogSegment`.
            return;
        }
        self.output.checkpoint_parts = complete_checkpoint;
        // Keep the commit at the checkpoint version (if any) before clearing all older commits.
        self.output.latest_commit_file = self
            .output
            .ascending_commit_files
            .last()
            .filter(|c| c.version == version)
            .cloned();
        // Log replay only uses commits/compactions after a complete checkpoint
        self.output.ascending_commit_files.clear();
        self.output.ascending_compaction_files.clear();
        // Drop CRC file if older than checkpoint (CRC must be >= checkpoint version)
        if self
            .output
            .latest_crc_file
            .as_ref()
            .is_some_and(|crc| crc.version < version)
        {
            self.output.latest_crc_file = None;
        }
    }
}

/// Number of versions covered by each backward checkpoint search window.
const BACKWARD_SCAN_WINDOW_SIZE: u64 = 1000;

impl LogSegmentFiles {
    /// Latest version represented by an original commit or a complete checkpoint.
    pub(crate) fn latest_snapshot_version(&self) -> Option<Version> {
        self.ascending_commit_files
            .last()
            .map(|f| f.version)
            .max(self.checkpoint_parts.first().map(|f| f.version))
    }

    /// Assembles a `LogSegmentFiles` from `fs_files` (an iterator of files
    /// listed from storage) and `log_tail` (catalog-provided commits).
    ///
    /// - `fs_files`: files listed from storage in ascending version order
    /// - `log_tail`: list of commits that takes precedence over the filesystem ones
    /// - `start_version`: start version of the entire listing range provided; in practice, this is
    ///   the lower bound (inclusive) for log_tail entries included in the result
    /// - `end_version`: upper bound (inclusive) on versions to include, `None` means no bound
    /// - `checkpoint_handling`: whether complete checkpoints replace the replay base
    pub(crate) fn build_log_segment_files(
        fs_files: impl KernelResultIterator<ParsedLogPath>,
        log_tail: Vec<ParsedLogPath>,
        start_version: Version,
        end_version: Option<Version>,
        checkpoint_handling: CheckpointHandling,
    ) -> KernelResult<Self> {
        // `validate_catalog_managed_log_tail` enforces that log_tail is only commits, and
        // LogSegment checks no gaps/duplicates, so we don't duplicate that here
        debug_assert!(
            log_tail.iter().all(|entry| entry.is_commit()),
            "log_tail should only contain commits"
        );

        let log_tail_start_version = log_tail.first().map(|f| f.version);
        let mut acc = ListingAccumulator {
            end_version,
            checkpoint_handling,
            ..Default::default()
        };

        // Even when the catalog supplies every commit, only storage lists checkpoints, CRCs,
        // and compactions.
        for file_result in fs_files {
            let file = file_result?;

            // Track max published commit version from ALL filesystem Commit files,
            // including those that will be skipped because log_tail takes precedence.
            if matches!(file.file_type, LogPathFileType::Commit) {
                acc.output.max_published_version =
                    acc.output.max_published_version.max(Some(file.version));
            }

            // From its first version onward, the catalog determines which commits exist.
            if file.is_commit()
                && log_tail_start_version.is_some_and(|tail_start| file.version >= tail_start)
            {
                continue;
            }

            acc.maybe_flush_and_advance(file.version);
            acc.process_file(file);
        }

        let end = end_version.unwrap_or(Version::MAX);
        // Every retained storage commit precedes the catalog tail, so appending it keeps commits
        // in version order. A checkpoint from storage can be newer than some catalog commits.
        // LogSegment filters out commits at or below that checkpoint before replay.
        let filtered_log_tail = log_tail
            .into_iter()
            .filter(|entry| entry.version >= start_version && entry.version <= end);
        for file in filtered_log_tail {
            // Track max published version for published commits from the log_tail
            if matches!(file.file_type, LogPathFileType::Commit) {
                acc.output.max_published_version =
                    acc.output.max_published_version.max(Some(file.version));
            }

            acc.maybe_flush_and_advance(file.version);
            acc.process_file(file);
        }

        // At end of input there is no next version to trigger checkpoint selection.
        if let Some(gv) = acc.group_version {
            acc.select_checkpoint_for_group(gv);
        }

        // If checkpoint selection cleared the list, keep the commit it saved at that version.
        if let Some(commit_file) = acc.output.ascending_commit_files.last() {
            acc.output.latest_commit_file = Some(commit_file.clone());
        }

        Ok(acc.output)
    }

    pub(crate) fn ascending_commit_files(&self) -> &Vec<ParsedLogPath> {
        &self.ascending_commit_files
    }

    /// The staged (unpublished) commit files, in ascending version order.
    pub(crate) fn staged_commits(&self) -> impl Iterator<Item = &ParsedLogPath> {
        self.ascending_commit_files
            .iter()
            .filter(|f| f.file_type == LogPathFileType::StagedCommit)
    }

    pub(crate) fn ascending_commit_files_mut(&mut self) -> &mut Vec<ParsedLogPath> {
        &mut self.ascending_commit_files
    }

    pub(crate) fn checkpoint_parts(&self) -> &Vec<ParsedLogPath> {
        &self.checkpoint_parts
    }

    /// Iterator over every listed log path across all fields.
    pub(crate) fn iter_all_paths(&self) -> impl Iterator<Item = &ParsedLogPath> {
        self.ascending_commit_files
            .iter()
            .chain(&self.ascending_compaction_files)
            .chain(&self.checkpoint_parts)
            .chain(&self.latest_crc_file)
            .chain(&self.latest_commit_file)
    }

    /// Estimated heap size in bytes, best-effort estimate.
    pub(crate) fn estimated_heap_size_bytes(&self) -> usize {
        let vec_buffer_bytes = (self.ascending_commit_files.capacity()
            + self.ascending_compaction_files.capacity()
            + self.checkpoint_parts.capacity())
            * size_of::<ParsedLogPath>();
        let path_bytes: usize = self
            .iter_all_paths()
            .map(ParsedLogPath::estimated_heap_size_bytes)
            .sum();
        vec_buffer_bytes + path_bytes
    }

    /// List all commits between the provided `start_version` (inclusive) and `end_version`
    /// (inclusive). All other types are ignored.
    ///
    /// `log_tail` is a contiguous run of commits ending at the table's latest version. It takes
    /// precedence over the filesystem listing, and is required for catalog-managed tables, whose
    /// unbackfilled staged commits exist only here.
    pub(crate) fn list_commits(
        storage: &dyn StorageHandler,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        start_version: Option<Version>,
        end_version: Option<Version>,
    ) -> KernelResult<Self> {
        debug_assert!(
            log_tail.iter().all(|entry| entry.is_commit()),
            "log_tail should only contain commits"
        );
        let start = start_version.unwrap_or(0);
        let end = end_version.unwrap_or(Version::MAX);
        let fs_iter = list_delta_log_from_storage(storage, log_root, start, end)?;

        let log_tail_start_version = log_tail.first().map(|f| f.version);
        let mut listed_commits = Vec::new();
        let mut max_published_version: Option<Version> = None;
        // Filesystem commits, skipping any covered by the log_tail.
        for file_result in fs_iter {
            let file = file_result?;
            if file.file_type != LogPathFileType::Commit {
                continue;
            }
            max_published_version = max_published_version.max(Some(file.version));
            if log_tail_start_version.is_some_and(|tail_start| file.version >= tail_start) {
                continue;
            }
            should_process_log_file(&file); // warns if 0 bytes
            listed_commits.push(file);
        }

        // Log_tail commits, extending the filesystem prefix in ascending order.
        for file in log_tail {
            if file.version < start || file.version > end {
                continue;
            }
            if file.file_type == LogPathFileType::Commit {
                max_published_version = max_published_version.max(Some(file.version));
            }
            listed_commits.push(file);
        }

        let latest_commit_file = listed_commits.last().cloned();
        Ok(LogSegmentFiles {
            ascending_commit_files: listed_commits,
            latest_commit_file,
            max_published_version,
            ..Default::default()
        })
    }

    /// List all commit and checkpoint files with versions above the provided `start_version`
    /// (inclusive). If successful, this returns a `LogSegmentFiles`.
    ///
    /// The `log_tail` is an optional sequence of commits provided by the caller, e.g. via
    /// [`SnapshotBuilder::with_log_tail`]. It may contain either published or staged commits. The
    /// `log_tail` must strictly adhere to being a 'tail' — a contiguous cover of versions `X..=Y`
    /// where `Y` is the latest version of the table. If it overlaps with commits listed from the
    /// filesystem, the `log_tail` will take precedence for commits; non-commit files (CRC,
    /// checkpoints, compactions) are always taken from the filesystem.
    // TODO: encode some of these guarantees in the output types. e.g. we could have:
    // - SortedCommitFiles: Vec<ParsedLogPath>, is_ascending: bool, end_version: Version
    // - CheckpointParts: Vec<ParsedLogPath>, checkpoint_version: Version (guarantee all same
    //   version)
    #[instrument(name = "log.list", skip_all, fields(enable_call_frame, start = ?start_version, end = ?end_version), err)]
    pub(crate) fn list(
        storage: &dyn StorageHandler,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        start_version: Option<Version>,
        end_version: Option<Version>,
    ) -> KernelResult<Self> {
        Self::list_with_checkpoint_handling(
            storage,
            log_root,
            log_tail,
            start_version,
            end_version,
            CheckpointHandling::Adopt,
        )
    }

    pub(crate) fn list_with_checkpoint_handling(
        storage: &dyn StorageHandler,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        start_version: Option<Version>,
        end_version: Option<Version>,
        checkpoint_handling: CheckpointHandling,
    ) -> KernelResult<Self> {
        let start = start_version.unwrap_or(0);
        let end = end_version.unwrap_or(Version::MAX);
        let fs_iter = list_delta_log_from_storage(storage, log_root, start, end)?;
        Self::build_log_segment_files(fs_iter, log_tail, start, end_version, checkpoint_handling)
    }

    /// Discovers snapshot files using a `_last_checkpoint` hint, up to `end_version` when supplied.
    ///
    /// The hint determines where listing starts, but not which checkpoint is selected at a version.
    /// If the selected checkpoint differs from the hint, Kernel uses the selected checkpoint's
    /// fields. An AMT hint can supply a replay base through its manifest commit. If a conventional
    /// hint yields no complete checkpoint, Kernel searches older history when it has a target.
    ///
    /// An AMT hint has no checkpoint file, so its listing is accepted without one when the hint's
    /// manifest commit is listed or, for a snapshot that ends before that commit, when the hint
    /// embeds its checkpoint action. Commits the checkpoint action already covers are then dropped
    /// (see [`Self::trim_to_latest_checkpoint`]). A snapshot that ends before the manifest commit
    /// of a hint with no embedded action yields [`HintListing::AmtBaseMissing`].
    #[instrument(name = "log.list", skip_all, fields(enable_call_frame, start = ?Some(checkpoint_metadata.version), end = ?end_version), err)]
    pub(crate) fn list_with_checkpoint_hint(
        checkpoint_metadata: LastCheckpointHint,
        storage: &dyn StorageHandler,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        end_version: Option<Version>,
        metric_context: &SnapshotLoadMetricContext,
    ) -> KernelResult<HintListing> {
        let start = checkpoint_metadata.version;
        // Recovery may need catalog commits on either side of the hint.
        #[allow(unused_mut)]
        let mut listed_files = Self::list_with_checkpoint_handling(
            storage,
            log_root,
            log_tail.clone(),
            Some(start),
            end_version,
            CheckpointHandling::Adopt,
        )?;
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(manifest_commit_version) = checkpoint_metadata.amt_manifest_commit_version() {
            if listed_files.checkpoint_parts.is_empty() {
                if !validate_amt_listing(
                    &listed_files,
                    checkpoint_metadata.version,
                    manifest_commit_version,
                    checkpoint_metadata.amt_checkpoint_action(),
                    end_version,
                )? {
                    let listing = LastCheckpointHintListing::listed(
                        listed_files,
                        end_version,
                        checkpoint_metadata,
                    )?;
                    return Ok(HintListing::AmtBaseMissing(listing));
                }
                listed_files.trim_to_latest_checkpoint(
                    checkpoint_metadata.version,
                    manifest_commit_version,
                );
            }
            let listing = LastCheckpointHintListing::listed(
                listed_files,
                end_version,
                checkpoint_metadata,
            )?;
            return Ok(HintListing::Listed(listing));
        }

        let Some(latest_checkpoint) = listed_files.checkpoint_parts.last() else {
            let target = end_version.or_else(|| listed_files.latest_snapshot_version());
            drop(listed_files);
            let recovered = match target {
                Some(target_version) => Self::list_checkpoint_windows(
                    storage,
                    log_root,
                    log_tail,
                    target_version,
                    Some(start),
                )
                .map(|files| LastCheckpointHintListing {
                    files,
                    target_version,
                    retained_hint: None,
                }),
                None => Err(KernelError::invalid_checkpoint(
                    "Had a _last_checkpoint hint but didn't find any checkpoints",
                )),
            };
            metric_context.record_checkpoint_hint_outcome(if recovered.is_ok() {
                CheckpointHintOutcome::Recovered
            } else {
                CheckpointHintOutcome::RecoveryFailed
            });
            return recovered.map(HintListing::Listed);
        };
        let outcome = if latest_checkpoint.version != checkpoint_metadata.version {
            info!(
                "_last_checkpoint hint is out of date. _last_checkpoint version: {}. Using actual most recent: {}",
                checkpoint_metadata.version, latest_checkpoint.version
            );
            CheckpointHintOutcome::UsedNewerCheckpoint
        } else if !checkpoint_metadata.applies_to(&listed_files.checkpoint_parts) {
            // Expected whenever a writer checkpoints a version another writer already checkpointed
            // and leaves the hint alone. `applies_to` also makes `LogSegment::checkpoint_hint`
            // yield `None`, so this logs exactly when the hint's fields get dropped.
            debug!(
                version = checkpoint_metadata.version,
                hint_parts = checkpoint_metadata.parts.unwrap_or(1),
                selected_parts = listed_files.checkpoint_parts.len(),
                selected_checkpoint_part = %latest_checkpoint.filename,
                "_last_checkpoint hint describes a different checkpoint than the one selected at \
                 this version; using the checkpoint file's own fields"
            );
            CheckpointHintOutcome::UsedDifferentCheckpoint
        } else {
            CheckpointHintOutcome::UsedHint
        };
        metric_context.record_checkpoint_hint_outcome(outcome);
        LastCheckpointHintListing::listed(listed_files, end_version, checkpoint_metadata)
            .map(HintListing::Listed)
    }

    /// Drops the commits and compactions that the latest checkpoint action already covers, for a
    /// listing from an AMT hint at `checkpoint_version` whose action was added in manifest commit
    /// `manifest_commit_version`. The action holds the table state through `checkpoint_version`,
    /// so only later commits need replay. The hinted commit stays when it is the manifest commit,
    /// whose checkpoint action replay reads, or when no later commit is listed, so the segment
    /// keeps a commit at its end version.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn trim_to_latest_checkpoint(
        &mut self,
        checkpoint_version: Version,
        manifest_commit_version: Version,
    ) {
        let has_later_commit = self
            .ascending_commit_files
            .last()
            .is_some_and(|commit| commit.version > checkpoint_version);
        if manifest_commit_version > checkpoint_version && has_later_commit {
            self.ascending_commit_files
                .retain(|commit| commit.version > checkpoint_version);
            self.ascending_compaction_files
                .retain(|compaction| compaction.version > checkpoint_version);
        }
    }

    /// Lists a snapshot ending at `end_version` from the content root that `last_manifest_commit`,
    /// read from the snapshot's newest commit, points at. The manifest commit it names is at or
    /// before `end_version`, so its checkpoint action is listed and supplies the base. A complete
    /// checkpoint file at or after the content root takes precedence, as with any listing.
    ///
    /// # Errors
    /// Returns an error if the listing is not a valid AMT listing from that content root (see
    /// [`validate_amt_listing`]) or cannot be read.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) fn list_from_last_manifest_commit(
        storage: &dyn StorageHandler,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        last_manifest_commit: &LastManifestCommit,
        end_version: Version,
    ) -> KernelResult<Self> {
        let to_version = |v: i64| {
            Version::try_from(v).map_err(|_| {
                KernelError::internal_error(format!("negative lastManifestCommit version {v}"))
            })
        };
        let checkpoint_version = to_version(last_manifest_commit.content_root_version)?;
        let manifest_commit_version = to_version(last_manifest_commit.version)?;
        let mut listed_files = Self::list(
            storage,
            log_root,
            log_tail,
            Some(checkpoint_version),
            Some(end_version),
        )?;
        if listed_files.checkpoint_parts.is_empty() {
            if !validate_amt_listing(
                &listed_files,
                checkpoint_version,
                manifest_commit_version,
                None,
                Some(end_version),
            )? {
                return Err(KernelError::invalid_checkpoint(format!(
                    "AMT manifest commit {manifest_commit_version} is after snapshot version \
                     {end_version} and has no embedded checkpoint action"
                )));
            }
            listed_files.trim_to_latest_checkpoint(checkpoint_version, manifest_commit_version);
        }
        Ok(listed_files)
    }

    /// Lists files through `end_version` back to the most recent complete checkpoint, version
    /// zero, or an uncovered gap. Snapshot construction verifies the replay base of a suffix
    /// above a gap, which can contain a checkpoint action in a manifest commit.
    ///
    /// To find the checkpoint without a full forward listing from version 0, this scans backward
    /// from `end_version` in windows of [`BACKWARD_SCAN_WINDOW_SIZE`] versions, stopping at the
    /// first complete checkpoint. An empty window can be crossed only if the catalog supplies
    /// every commit in it.
    /// Then, all files from the windows that were scanned are combined with `log_tail` to produce a
    /// log segment rooted at the checkpoint version (or version 0 if no checkpoint) with all
    /// commits after the checkpoint version. A log_tail commit at exactly the checkpoint
    /// version may be included at this stage but will be filtered out by `LogSegment::try_new`.
    ///
    /// For example, given the desired end_version = 12500 and a checkpoint at v8900:
    /// - Window 1 [11501, 12501): no checkpoint -> continue
    /// - Window 2 [10501, 11501): no checkpoint -> continue
    /// - Window 3 [9501, 10501): no checkpoint -> continue
    /// - Window 4 [8501, 9501): checkpoint at v8900 found -> stop
    ///
    /// All files from windows 1-4 are combined with `log_tail` to produce a log segment
    /// rooted at the checkpoint at v8900 with all commits from v8901 to v12500.
    pub(crate) fn list_with_backward_checkpoint_scan(
        storage: &dyn StorageHandler,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        end_version: Version,
    ) -> KernelResult<Self> {
        Self::list_checkpoint_windows(storage, log_root, log_tail, end_version, None)
    }

    /// Searches below a stale hint or through the target when there is no usable hint.
    /// For example, if the hint names missing checkpoint 10 and the target is 12, the search
    /// starts at 9. A checkpoint at 8 and commits 9 through 12 can reconstruct the snapshot.
    #[instrument(
        name = "log.list_with_backward_checkpoint_scan",
        skip_all,
        fields(enable_call_frame, end = end_version, hint = hint_version),
        err
    )]
    fn list_checkpoint_windows(
        storage: &dyn StorageHandler,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        end_version: Version,
        hint_version: Option<Version>,
    ) -> KernelResult<Self> {
        let mut upper = match hint_version {
            Some(hint) => hint.checked_sub(1),
            None => Some(end_version),
        };
        let catalog_range = log_tail
            .first()
            .zip(log_tail.last())
            .map(|(first, last)| first.version..=last.version);
        let mut windows = Vec::new();
        let mut start = 0;
        let mut gap = None;
        // Keep the files from each window for replay. Stop at the first complete checkpoint,
        // version zero, or an empty window whose commits the catalog cannot supply in full.
        while let Some(end) = upper {
            let lower = end.saturating_sub(BACKWARD_SCAN_WINDOW_SIZE - 1);
            let files: Vec<_> =
                list_delta_log_from_storage(storage, log_root, lower, end)?.try_collect()?;
            if files.is_empty() {
                // Catalog tails are contiguous. If either endpoint is uncovered, an older
                // checkpoint cannot bridge the gap. At zero, normal segment validation applies.
                if lower == 0 {
                    break;
                }
                gap = match &catalog_range {
                    Some(range) if range.contains(&lower) => {
                        (*range.end() < end).then(|| *range.end() + 1)
                    }
                    _ => Some(lower),
                };
                if let Some(missing) = gap {
                    // Only a checkpoint in the newer files can cover this gap.
                    start = missing.saturating_add(1);
                    break;
                }
            } else {
                let checkpoint = find_complete_checkpoint_version(&files);
                windows.push(files);
                if let Some(version) = checkpoint {
                    start = version;
                    break;
                }
            }
            upper = lower.checked_sub(1);
        }
        // A checkpoint that reappeared at or above the hint can cover a gap below it.
        // Rereading through the pinned target also detects a commit that disappeared.
        let suffix = hint_version
            .map(|hint| list_delta_log_from_storage(storage, log_root, hint, end_version))
            .transpose()?;
        let files = windows
            .into_iter()
            .rev()
            .flatten()
            .map(Ok)
            .chain(suffix.into_iter().flatten());
        let files = Self::build_log_segment_files(
            files,
            log_tail,
            start,
            Some(end_version),
            CheckpointHandling::Adopt,
        )?;
        // A newer commit may itself contain a manifest checkpoint. The snapshot builder
        // checks that it covers the prefix when no checkpoint file was found.
        if files.checkpoint_parts.is_empty() && files.ascending_commit_files.is_empty() {
            if let Some(missing) = gap {
                return Err(KernelError::MissingVersion(missing));
            }
            if hint_version.is_some() {
                // An empty recovery listing cannot reconstruct the table seen by the first list.
                return Err(KernelError::MissingVersion(0));
            }
        }
        Ok(files)
    }
}
