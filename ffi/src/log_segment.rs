//! Read-only access to the log segment retained by a snapshot.

use delta_kernel::log_segment::LogSegment;

use crate::handle::Handle;
use crate::log_path::{FfiLogPath, LogPathArray, LogPathBacking};
use crate::{
    FfiSlice, KernelStringSlice, NullableCvoid, OptionalValue, SharedSnapshot, kernel_string_slice,
    optional_pointer,
};

/// The files and publication state retained by a snapshot's log segment.
///
/// All pointers, including nested strings and arrays, are borrowed for the duration of the
/// [`LogSegmentVisitor`] callback only. Empty arrays may have a null pointer. Optional file
/// pointers are null when absent. This describes retained state; it does not refresh the snapshot
/// or establish whether its version or publication watermark is still current.
#[repr(C)]
pub struct FfiLogSegment {
    /// URL of the table's `_delta_log` directory.
    pub log_root: KernelStringSlice,
    /// Last version represented by this segment.
    pub end_version: u64,
    /// Selected checkpoint version, if any.
    pub checkpoint_version: OptionalValue<u64>,
    /// Retained commit files in ascending version order, including staged commits.
    pub commit_files: LogPathArray,
    /// Retained log compaction files, sorted by start version then end version, both ascending.
    pub compaction_files: LogPathArray,
    /// Selected checkpoint's top-level files. Does not enumerate checkpoint sidecars.
    pub checkpoint_files: LogPathArray,
    /// Retained latest commit, which may be present even when `commit_files` is empty.
    pub latest_commit_file: *const FfiLogPath,
    /// Retained latest CRC file; its version may precede `end_version`.
    pub latest_crc_file: *const FfiLogPath,
    /// Highest published commit version recorded by this segment.
    /// `None` means no publication watermark is recorded, not that checkpoint or table
    /// versions are unpublished. Retained `_staged_commits/` paths at or below the
    /// watermark represent commits already known to be published.
    pub max_published_version: OptionalValue<u64>,
}

/// Receives the complete segment once. Before returning, copy any values needed after the callback.
pub type LogSegmentVisitor = extern "C" fn(context: NullableCvoid, segment: *const FfiLogSegment);

/// Visits the snapshot's retained log segment without engine I/O or snapshot reconstruction.
///
/// The snapshot is borrowed, not consumed. `context` is passed unchanged to `visitor` and may be
/// null. The callback runs exactly once and all supplied memory expires when it returns.
///
/// # Safety
///
/// `snapshot` must be a valid handle for the entire call. The callback must not free or consume
/// the snapshot, retain borrowed pointers, or unwind across the FFI boundary.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_log_segment(
    snapshot: Handle<SharedSnapshot>,
    context: NullableCvoid,
    visitor: LogSegmentVisitor,
) {
    let snapshot = unsafe { snapshot.as_ref() };
    with_log_segment(snapshot.log_segment(), |segment| visitor(context, segment));
}

/// Calls `visitor` once with a borrowed C-layout view of the retained log segment.
///
/// The view and every nested pointer expire when `visitor` returns. Copy any retained values
/// during the callback. This uses the same representation as [`snapshot_log_segment`] without
/// requiring a snapshot handle.
///
/// cbindgen:ignore
pub fn with_log_segment<T>(segment: &LogSegment, visitor: impl FnOnce(&FfiLogSegment) -> T) -> T {
    let files = &segment.listed;
    let commit_backing: Vec<_> = files
        .ascending_commit_files
        .iter()
        .map(LogPathBacking::new)
        .collect();
    let compaction_backing: Vec<_> = files
        .ascending_compaction_files
        .iter()
        .map(LogPathBacking::new)
        .collect();
    let checkpoint_backing: Vec<_> = files
        .checkpoint_parts
        .iter()
        .map(LogPathBacking::new)
        .collect();
    let latest_commit_backing = files.latest_commit_file.as_ref().map(LogPathBacking::new);
    let latest_crc_backing = files.latest_crc_file.as_ref().map(LogPathBacking::new);
    let commits: Vec<_> = commit_backing.iter().map(LogPathBacking::as_ffi).collect();
    let compactions: Vec<_> = compaction_backing
        .iter()
        .map(LogPathBacking::as_ffi)
        .collect();
    let checkpoints: Vec<_> = checkpoint_backing
        .iter()
        .map(LogPathBacking::as_ffi)
        .collect();
    let latest_commit = latest_commit_backing.as_ref().map(LogPathBacking::as_ffi);
    let latest_crc = latest_crc_backing.as_ref().map(LogPathBacking::as_ffi);
    let log_root = segment.log_root.as_str();
    let value = FfiLogSegment {
        log_root: kernel_string_slice!(log_root),
        end_version: segment.end_version,
        checkpoint_version: segment.checkpoint_version.into(),
        // These arrays and their strings remain alive until the callback returns.
        commit_files: unsafe { FfiSlice::new_unsafe(&commits) },
        compaction_files: unsafe { FfiSlice::new_unsafe(&compactions) },
        checkpoint_files: unsafe { FfiSlice::new_unsafe(&checkpoints) },
        latest_commit_file: optional_pointer(latest_commit.as_ref()),
        latest_crc_file: optional_pointer(latest_crc.as_ref()),
        max_published_version: files.max_published_version.into(),
    };
    visitor(&value)
}

#[cfg(all(test, feature = "default-engine-base"))]
mod tests {
    use std::collections::HashMap;
    use std::ptr::NonNull;
    use std::sync::Arc;

    use delta_kernel::actions::{Metadata, Protocol};
    use delta_kernel::log_segment_files::LogSegmentFiles;
    use delta_kernel::path::{ListingDirectory, ParsedLogPath};
    use delta_kernel::schema::schema_ref;
    use delta_kernel::snapshot::Snapshot;
    use delta_kernel::table_configuration::TableConfiguration;
    use delta_kernel::table_features::TableFeature;
    use delta_kernel::{LogPath, Version};
    use test_utils::{compacted_log_path_for_versions, create_log_path, delta_path_for_version};
    use url::Url;

    use super::*;
    use crate::{TryFromStringSlice, free_snapshot};

    #[derive(Default, Debug, PartialEq)]
    struct CapturedLogSegment {
        visits: usize,
        root: String,
        version: Version,
        checkpoint_version: Option<Version>,
        commits: Vec<LogPath>,
        compactions: Vec<LogPath>,
        checkpoints: Vec<LogPath>,
        latest_commit: Option<LogPath>,
        latest_crc: Option<LogPath>,
        published: Option<Version>,
    }

    fn version(value: &OptionalValue<Version>) -> Option<Version> {
        match value {
            OptionalValue::Some(value) => Some(*value),
            OptionalValue::None => None,
        }
    }

    extern "C" fn capture(context: NullableCvoid, segment: *const FfiLogSegment) {
        let captured = unsafe { &mut *context.unwrap().as_ptr().cast::<CapturedLogSegment>() };
        let segment = unsafe { &*segment };
        captured.visits += 1;
        captured.root = unsafe { String::try_from_slice(&segment.log_root) }.unwrap();
        captured.version = segment.end_version;
        captured.checkpoint_version = version(&segment.checkpoint_version);
        captured.commits = unsafe { segment.commit_files.log_paths() }.unwrap();
        captured.compactions = unsafe { segment.compaction_files.log_paths() }.unwrap();
        captured.checkpoints = unsafe { segment.checkpoint_files.log_paths() }.unwrap();
        captured.latest_commit = unsafe { segment.latest_commit_file.as_ref() }
            .map(|file| unsafe { file.log_path() }.unwrap());
        captured.latest_crc = unsafe { segment.latest_crc_file.as_ref() }
            .map(|file| unsafe { file.log_path() }.unwrap());
        captured.published = version(&segment.max_published_version);
    }

    #[rstest::rstest]
    #[case::json_only(None, false, false)]
    #[case::checkpoint_and_tail(Some(1), false, false)]
    #[case::checkpoint_at_end(Some(3), false, false)]
    #[case::checkpoint_without_commit_metadata(Some(3), false, true)]
    #[case::staged_paths_with_compaction(None, true, false)]
    fn snapshot_segment_export_preserves_retained_files(
        #[case] checkpoint: Option<Version>,
        #[case] staged_and_compacted: bool,
        #[case] absent_metadata: bool,
        #[values(false, true)] compact: bool,
    ) {
        let snapshot = snapshot_with_fake_log_segment(
            checkpoint,
            staged_and_compacted,
            absent_metadata,
            compact,
        );
        let segment = snapshot.log_segment();
        let root = segment.log_root.clone();
        let files = &segment.listed;
        // Cloning keeps the exported snapshot's compact locations unresolved for the callback.
        let expected_file =
            |path: &ParsedLogPath| LogPath::try_new(path.location.clone().to_file_meta()).unwrap();
        let expected_commits: Vec<_> = files
            .ascending_commit_files
            .iter()
            .map(expected_file)
            .collect();
        let expected_compactions: Vec<_> = files
            .ascending_compaction_files
            .iter()
            .map(expected_file)
            .collect();
        let expected_checkpoints: Vec<_> =
            files.checkpoint_parts.iter().map(expected_file).collect();
        let expected_latest = files.latest_commit_file.as_ref().map(expected_file);
        let expected_crc = files.latest_crc_file.as_ref().map(expected_file);
        let expected_published = files.max_published_version;
        // The Rust borrowed-view helper and the C callback expose identical owned copies.
        let mut direct = CapturedLogSegment::default();
        with_log_segment(segment, |value| {
            capture(Some(NonNull::from(&mut direct).cast()), value);
        });
        let snapshot: Handle<SharedSnapshot> = Arc::new(snapshot).into();
        let mut captured = CapturedLogSegment::default();
        unsafe {
            snapshot_log_segment(
                snapshot.shallow_copy(),
                Some(NonNull::from(&mut captured).cast()),
                capture,
            );
            // The getter borrows the handle; its owner can still use and release it.
            assert_eq!(snapshot.as_ref().version(), 3);
            free_snapshot(snapshot);
        }
        assert_eq!(captured.visits, 1);
        assert_eq!(captured, direct);
        assert_eq!(captured.root, root.as_str());
        assert_eq!(captured.version, 3);
        assert_eq!(captured.checkpoint_version, checkpoint);
        assert_eq!(captured.commits, expected_commits);
        assert_eq!(captured.compactions, expected_compactions);
        assert_eq!(captured.checkpoints, expected_checkpoints);
        assert_eq!(captured.latest_commit, expected_latest);
        assert_eq!(captured.latest_crc, expected_crc);
        assert_eq!(captured.published, expected_published);
    }

    /// Builds a version-3 snapshot from fake log file metadata. It writes and reads no files.
    ///
    /// Don't build this snapshot with `TestTableBuilder`. Even with in-memory storage, Miri
    /// interprets every commit, Parquet file, checkpoint, and CRC it writes, and the snapshot load
    /// that reads them back, turning seconds of Miri time into minutes. `snapshot_log_segment`
    /// reads only file metadata the snapshot already holds, so none of that work reaches the
    /// `unsafe` FFI code Miri checks.
    fn snapshot_with_fake_log_segment(
        checkpoint: Option<Version>,
        staged_and_compacted: bool,
        absent_metadata: bool,
        compact: bool,
    ) -> Snapshot {
        let table_root = Url::parse("memory:///retained/").unwrap();
        let directory = ListingDirectory::new("memory:///retained/_delta_log/").unwrap();
        let fake_log_file = |version, suffix| -> ParsedLogPath {
            let mut file: ParsedLogPath =
                create_log_path(table_root.as_str(), delta_path_for_version(version, suffix))
                    .into();
            let kind = match suffix {
                "json" => 0,
                "checkpoint.parquet" => 1,
                "crc" => 2,
                _ => panic!("unexpected fixture suffix: {suffix}"),
            };
            // Give each file a unique size and timestamp so the test catches an export that
            // reports another file's values.
            let file_id = version * 10 + kind;
            file.location.size = 100 + file_id;
            file.location.last_modified = 1_000 + i64::try_from(file_id).unwrap();
            if compact {
                let location = directory
                    .file(
                        file.filename(),
                        file.location.last_modified,
                        file.location.size,
                    )
                    .unwrap();
                return LogPath::try_from_listed_file(location).unwrap().into();
            }
            file
        };
        let mut files = LogSegmentFiles {
            ascending_commit_files: (checkpoint.map_or(0, |version| version + 1)..=3)
                .map(|version| fake_log_file(version, "json"))
                .collect(),
            checkpoint_parts: checkpoint
                .map(|version| fake_log_file(version, "checkpoint.parquet"))
                .into_iter()
                .collect(),
            latest_commit_file: Some(fake_log_file(3, "json")),
            // `LogSegment::try_new` rejects a CRC older than the checkpoint.
            latest_crc_file: checkpoint
                .is_none_or(|version| version <= 2)
                .then(|| fake_log_file(2, "crc")),
            max_published_version: Some(3),
            ..Default::default()
        };
        if staged_and_compacted {
            // Model a catalog log tail that still supplies staged v3 after v3.json is published.
            // The segment marks v3 as published but keeps the staged path, which the export must
            // report unchanged.
            let last = files.ascending_commit_files.last_mut().unwrap();
            let mut metadata = last.location.to_file_meta();
            metadata.location = table_root
                .join("_delta_log/_staged_commits/00000000000000000003.550e8400-e29b-41d4-a716-446655440000.json")
                .unwrap();
            *last = ParsedLogPath::new(metadata).unwrap();
            files.latest_commit_file = Some(last.clone());
            let mut compaction: ParsedLogPath = create_log_path(
                table_root.as_str(),
                compacted_log_path_for_versions(0, 1, "json"),
            )
            .into();
            // File ID 40 is above every ID `fake_log_file` assigns (at most 32), so this
            // compaction file's size and timestamp stay unique.
            compaction.location.size = 140;
            compaction.location.last_modified = 1_040;
            files.ascending_compaction_files.push(compaction);
        }
        if absent_metadata {
            files.latest_commit_file = None;
            files.latest_crc_file = None;
            files.max_published_version = None;
        }
        let root = table_root.join("_delta_log/").unwrap();
        let metadata = Metadata::try_new(
            None,
            None,
            schema_ref! { nullable "id": INTEGER },
            vec![],
            0,
            HashMap::new(),
        )
        .unwrap();
        let protocol =
            Protocol::try_new(1, 2, None::<Vec<TableFeature>>, None::<Vec<TableFeature>>).unwrap();
        let configuration = TableConfiguration::try_new(metadata, protocol, table_root, 3).unwrap();
        Snapshot::new(
            LogSegment::try_new(files, root.clone(), Some(3), None).unwrap(),
            configuration,
        )
        .unwrap()
    }
}
