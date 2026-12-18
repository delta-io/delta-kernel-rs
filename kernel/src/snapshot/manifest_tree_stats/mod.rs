//! Completes a CRC's file stats from the manifest trees of adaptiveMetadata manifest commits.

use std::ops::RangeInclusive;
use std::sync::Arc;

use tracing::warn;

use super::{Snapshot, unresolved_crc};
use crate::actions::{CheckpointAction, LastManifestCommit};
use crate::content_tree::read_commit_file_actions;
use crate::crc::{Crc, FileStatsDelta, FileStatsState, apply_file_stats};
use crate::{Engine, KernelError, KernelResult, Version, version_as_i64};

impl Snapshot {
    /// Completes `crc`'s [pending](FileStatsState::PendingManifestTrees) file stats with the file
    /// changes each pending manifest commit records in its tree (see
    /// [`read_commit_file_actions`]). Returns `crc` unchanged when its file stats are not pending.
    ///
    /// Only the manifest commits' trees are read, so the cost depends on the commits' changes, not
    /// on the table size.
    ///
    /// A wrong CRC fails the readers that validate against it, so the completed file count must
    /// fall in the range of live files the newest tree's root allows. A writer that commits the
    /// same data file path twice, for one, makes the two disagree.
    ///
    /// # Errors
    /// Returns [`KernelError::ChecksumWriteUnsupported`] if a tree holds entries kernel cannot read
    /// or changes of more than its own commit, or if the counts disagree.
    pub(super) fn complete_file_stats_from_manifest_trees(
        &self,
        engine: &dyn Engine,
        crc: Arc<Crc>,
    ) -> KernelResult<Arc<Crc>> {
        let FileStatsState::PendingManifestTrees {
            base,
            manifest_commits,
        } = &crc.file_stats_state
        else {
            return Ok(crc);
        };
        // Bin the changes like the base histogram, so the two can be merged.
        let bin_boundaries = base
            .file_size_histogram()
            .map(|histogram| histogram.sorted_bin_boundaries());
        let mut delta: Option<FileStatsDelta> = None;
        let mut live_files = None;
        for &version in manifest_commits {
            let (commit, live) =
                self.manifest_commit_file_stats(engine, version, bin_boundaries)?;
            match delta.as_mut() {
                Some(delta) => delta.accumulate(&commit),
                None => delta = Some(commit),
            }
            live_files = Some((version, live));
        }
        let stats = match &delta {
            Some(delta) => apply_file_stats(base, delta),
            None => base.clone(),
        };
        // No commit after the newest manifest commit has file actions, so its tree's live files
        // are the table's.
        if let Some((version, live_files)) = live_files
            && !live_files.contains(&stats.num_files())
        {
            let (min, max) = live_files.into_inner();
            warn!(
                num_files = stats.num_files(),
                min,
                max,
                "Not writing a CRC whose file count disagrees with manifest commit {version}"
            );
            return Err(unresolved_crc(&format!(
                "the file changes of the manifest commits count {} files, but the tree of \
                 manifest commit {version} holds between {min} and {max} live files",
                stats.num_files()
            )));
        }
        let mut crc = crc.as_ref().clone();
        crc.file_stats_state = FileStatsState::Complete(stats);
        Ok(Arc::new(crc))
    }

    /// The file changes of the manifest commit at `version`, read from its tree and binned by
    /// `bin_boundaries` (the default bins when `None`), and the number of live files in the tree.
    fn manifest_commit_file_stats(
        &self,
        engine: &dyn Engine,
        version: Version,
        bin_boundaries: Option<&[i64]>,
    ) -> KernelResult<(FileStatsDelta, RangeInclusive<i64>)> {
        let checkpoint = self.manifest_commit_checkpoint_action(engine, version)?;
        let actions =
            read_commit_file_actions(engine, &checkpoint, self.table_root()).map_err(|error| {
                match error.without_backtrace() {
                    KernelError::Unsupported(reason) => unresolved_crc(&format!(
                        "cannot count the files of manifest commit {version}: {reason}"
                    )),
                    _ => error,
                }
            })?;
        let delta =
            FileStatsDelta::try_compute_for_txn(&actions.adds, &actions.removes, bin_boundaries)?;
        Ok((delta, actions.live_files))
    }

    /// The checkpoint action of the manifest commit at `version`, whose content root is at its own
    /// version. Reuses this snapshot's latest checkpoint action when it is that commit's, so a
    /// post-commit snapshot reads no commit file.
    fn manifest_commit_checkpoint_action(
        &self,
        engine: &dyn Engine,
        version: Version,
    ) -> KernelResult<Arc<CheckpointAction>> {
        let version_i64 = version_as_i64(version)?;
        if let Some(latest) = self.checkpoint_action.get().cloned().flatten()
            && latest.version() == version_i64
            && latest.content_root_version() == version_i64
        {
            return Ok(latest);
        }
        let pointer = LastManifestCommit::new(version_i64, version_i64)?;
        let checkpoint = self
            .log_segment
            .read_last_checkpoint_action_from_pointer(engine, &pointer)?;
        Ok(Arc::new(checkpoint))
    }
}

#[cfg(test)]
mod tests;
