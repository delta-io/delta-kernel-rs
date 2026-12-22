//! Snapshot-specific assembly of one borrowed callback payload.
//!
//! Shared backing storage and its lifetime rules live beside the FFI types in
//! [`crate::delta_types`].

#[cfg(feature = "adaptive-metadata-in-dev")]
use delta_kernel::KernelError;
use delta_kernel::KernelResult;
use delta_kernel::snapshot::{SnapshotHint, SnapshotHintFreshness};

use super::{FfiSnapshotHint, FfiSnapshotHintFreshness};
use crate::delta_types::{CheckpointBacking, CrcBacking, MetadataBacking, ProtocolBacking};
use crate::log_path::LogPathBacking;
use crate::{FfiSlice, optional_pointer};

/// Calls `visitor` once with a complete borrowed C-layout view of `hint`.
///
/// The view and every nested pointer are valid only until `visitor` returns. Copy any values
/// retained afterward. This uses the same representation and validation as
/// [`super::snapshot_to_snapshot_hint`] without requiring FFI engine or snapshot handles.
///
/// cbindgen:ignore
pub fn with_snapshot_hint<T>(
    hint: &SnapshotHint,
    visitor: impl FnOnce(&FfiSnapshotHint) -> T,
) -> KernelResult<T> {
    #[cfg(feature = "adaptive-metadata-in-dev")]
    if hint.crc().is_some_and(|crc| {
        crc.last_manifest_commit().is_some()
            || crc
                .all_files()
                .is_some_and(|files| files.iter().any(|add| add.back_reference().is_some()))
    }) {
        return Err(KernelError::unsupported(
            "typed snapshot hint export cannot represent CRC lastManifestCommit or Add backReference",
        ));
    }
    let files = hint.log_segment_files();
    // Checkpoint adoption can retain the latest commit separately from replay files.
    let mut paths: Vec<_> = files
        .checkpoint_parts
        .iter()
        .chain(&files.ascending_commit_files)
        .chain(&files.ascending_compaction_files)
        .chain(files.latest_commit_file.iter())
        .chain(files.latest_crc_file.iter())
        .map(LogPathBacking::new)
        .collect();
    // Replay paths form long ordered runs. An adaptive sort merges retained checkpoint and
    // latest-file entries into those runs before adjacent deduplication.
    paths.sort_by(|left, right| left.location().cmp(right.location()));
    paths.dedup_by(|left, right| left.location() == right.location());
    let path_views: Vec<_> = paths.iter().map(LogPathBacking::as_ffi).collect();
    let protocol = ProtocolBacking::new(hint.protocol());
    let metadata = MetadataBacking::new(hint.metadata());
    let checkpoint = hint
        .last_checkpoint_hint()
        .map(CheckpointBacking::try_new)
        .transpose()?;
    let crc = hint.crc().map(CrcBacking::new);
    let checkpoint_view = checkpoint.as_ref().map(CheckpointBacking::as_ffi);
    let crc_view = crc.as_ref().map(CrcBacking::as_ffi);
    let value = FfiSnapshotHint {
        version: hint.version(),
        freshness: match hint.freshness() {
            SnapshotHintFreshness::Latest => FfiSnapshotHintFreshness::Latest,
            SnapshotHintFreshness::Unverified => FfiSnapshotHintFreshness::Unverified,
        },
        log_paths: unsafe { FfiSlice::new_unsafe(&path_views) },
        protocol: protocol.as_ffi(),
        metadata: metadata.as_ffi(),
        last_checkpoint: optional_pointer(checkpoint_view.as_ref()),
        crc: optional_pointer(crc_view.as_ref()),
        publication_watermark: hint.publication_watermark().into(),
        checkpoint_type: hint.checkpoint_type().map(Into::into).into(),
    };
    Ok(visitor(&value))
}
