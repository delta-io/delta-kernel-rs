//! Completes a CRC's file stats from the manifest trees of adaptiveMetadata manifest commits.

use std::sync::Arc;

use super::{Snapshot, unresolved_crc};
use crate::actions::LastManifestCommit;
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
    /// # Errors
    /// Returns [`KernelError::ChecksumWriteUnsupported`] if a tree holds entries kernel cannot read
    /// or changes of more than its own commit.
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
        for &version in manifest_commits {
            let commit = self.manifest_commit_file_stats(engine, version, bin_boundaries)?;
            match delta.as_mut() {
                Some(delta) => delta.accumulate(&commit),
                None => delta = Some(commit),
            }
        }
        let stats = match &delta {
            Some(delta) => apply_file_stats(base, delta),
            None => base.clone(),
        };
        let mut crc = crc.as_ref().clone();
        crc.file_stats_state = FileStatsState::Complete(stats);
        Ok(Arc::new(crc))
    }

    /// The file changes of the manifest commit at `version`, read from its tree and binned by
    /// `bin_boundaries` (the default bins when `None`).
    fn manifest_commit_file_stats(
        &self,
        engine: &dyn Engine,
        version: Version,
        bin_boundaries: Option<&[i64]>,
    ) -> KernelResult<FileStatsDelta> {
        let pointer = LastManifestCommit::new(version_as_i64(version)?, version_as_i64(version)?)?;
        let checkpoint = self
            .log_segment
            .read_last_checkpoint_action_from_pointer(engine, &pointer)?;
        let actions =
            read_commit_file_actions(engine, &checkpoint, self.table_root()).map_err(|error| {
                match error.without_backtrace() {
                    KernelError::Unsupported(reason) => unresolved_crc(&format!(
                        "cannot count the files of manifest commit {version}: {reason}"
                    )),
                    _ => error,
                }
            })?;
        FileStatsDelta::try_compute_for_txn(&actions.adds, &actions.removes, bin_boundaries)
    }
}

#[cfg(test)]
mod tests;
