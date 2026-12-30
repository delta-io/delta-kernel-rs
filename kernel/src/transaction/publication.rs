use tracing::warn;

use crate::committer::{CatalogCommit, versions_are_contiguous};
use crate::utils::require;
use crate::{
    DeltaError, Engine, FileMeta, KernelError, KernelResult, Result, Snapshot, SnapshotRef,
    StorageHandler,
};

/// Recovers a published predecessor for a filesystem write based on a ratified downgrade.
pub(super) fn publish_staged_suffix(
    engine: &dyn Engine,
    snapshot: &Snapshot,
) -> Result<Option<SnapshotRef>> {
    let segment = snapshot.log_segment();
    let Some(staged_tail) = segment.staged_commit_suffix() else {
        return Ok(None);
    };
    let storage = engine.storage_handler();
    let mut confirmed_metadata = Vec::new();

    // Check from the newest destination back. Older staged paths can outlive publication.
    let mut first_pending = 0;
    for (index, path) in staged_tail.iter().enumerate().rev() {
        let commit = CatalogCommit::try_new(&segment.log_root, path)?;
        match storage.head(commit.published_location()) {
            Ok(metadata) => {
                confirmed_metadata.push(metadata);
                first_pending = index + 1;
                break;
            }
            Err(error) if matches!(error.without_backtrace(), KernelError::FileNotFound(_)) => (),
            Err(error) => return Err(error.into()),
        }
    }

    let pending = &staged_tail[first_pending..];
    if let [first, .., last] = pending {
        warn!(
            num_pending_commits = pending.len(),
            first_version = first.version,
            last_version = last.version,
            "More than one ratified commit appears unpublished after a downgrade"
        );
        // Compacted replay can omit original commits. Publication requires the staged suffix.
        let versions = pending.iter().map(|file| file.version);
        require!(
            versions_are_contiguous(versions.clone()),
            DeltaError::versions_not_contiguous(
                versions,
                first.version,
                last.version,
                snapshot.version(),
                None,
            )
            .into()
        );
    }
    // The protocol requires each version to be visible before publishing its successor.
    for path in pending {
        let commit = CatalogCommit::try_new(&segment.log_root, path)?;
        confirmed_metadata.push(copy_and_head(storage.as_ref(), &commit)?);
    }

    // Keep this snapshot's version and reuse metadata from the publication checks.
    let mut confirmed = confirmed_metadata.into_iter().peekable();
    let log_segment = segment.new_as_published_with(Some(snapshot.version()), |location| {
        confirmed
            .next_if(|file| &file.location == location)
            .map_or_else(|| storage.head(location), Ok)
    });
    match log_segment {
        Ok(Some(log_segment)) => snapshot.with_published_log_segment(log_segment).map(Some),
        Ok(None) => Ok(None),
        Err(error) if matches!(error.without_backtrace(), KernelError::FileNotFound(_)) => {
            // Log cleanup can remove old canonical commits after a checkpoint. Discover that
            // checkpoint at the same read version before attempting the successor.
            Snapshot::builder_for(snapshot.table_root())
                .at_version(snapshot.version())
                .build(engine)
                .map(Some)
        }
        Err(error) => Err(error.into()),
    }
}

fn copy_and_head(storage: &dyn StorageHandler, commit: &CatalogCommit) -> KernelResult<FileMeta> {
    let destination = commit.published_location();
    let source_error = match storage.copy_atomic(commit.location(), destination) {
        Ok(()) => None,
        Err(error) => match error.without_backtrace() {
            KernelError::FileAlreadyExists(_) => None,
            KernelError::FileNotFound(_) => Some(error),
            _ => return Err(error),
        },
    };
    // A competing publisher can remove the staged source after publishing the same commit.
    storage.head(destination).map_err(|error| {
        if matches!(error.without_backtrace(), KernelError::FileNotFound(_)) {
            source_error.unwrap_or(error)
        } else {
            error
        }
    })
}
