//! Tests for completing CRC file stats from the manifest trees of root manifest commits.

use rstest::rstest;
use tracing::Span;
use url::Url;

use crate::actions::{CheckpointAction, ContentRoot, LastManifestCommit};
use crate::arrow::array::AsArray as _;
use crate::arrow::datatypes::Int64Type;
use crate::committer::FileSystemCommitter;
use crate::content_tree::test_utils::{
    added_data_entry, data_manifest_entry, mumbling_bitmap, test_dv_info, write_manifest,
};
use crate::content_tree::{ContentTreeNodeEntry, ManifestInfo, TrackingStatus};
use crate::crc::{Crc, FileSizeHistogram, FileStats, FileStatsState};
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::SyncEngine;
use crate::path::ParsedLogPath;
use crate::snapshot::{ChecksumWriteResult, Snapshot, SnapshotRef};
use crate::transaction::UpdateTableOperation;
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    checkpoint_line, commit_files, setup_adaptive_metadata_table, write_commit,
};
use crate::unit_test_utils::parse_json_batch;
use crate::{Engine as _, KernelError, Version, version_as_i64};

// === Building trees ===

/// A root `Data` entry for `path` added at `sequence_number`, with `status` set by snapshot
/// `snapshot_id`.
fn data(
    path: &str,
    size: i64,
    status: TrackingStatus,
    sequence_number: i64,
    snapshot_id: i64,
) -> ContentTreeNodeEntry {
    let mut entry = added_data_entry(path, size, 1, 0, sequence_number);
    entry.tracking.status = status;
    entry.tracking.snapshot_id = Some(snapshot_id);
    entry
}

/// A leaf entry as a writer leaves it: `Added`, inheriting its tracking from its parent.
fn leaf_data(path: &str, size: i64) -> ContentTreeNodeEntry {
    let mut entry = added_data_entry(path, size, 1, 0, 0);
    entry.tracking.snapshot_id = None;
    entry.tracking.sequence_number = None;
    entry.tracking.file_sequence_number = None;
    entry.tracking.first_row_id = None;
    entry
}

/// The root `DataManifest` entry for the leaf at `path`, holding `files` entries, added at
/// `sequence_number` with `status` set by snapshot `snapshot_id`.
fn leaf(
    path: &str,
    files: i32,
    status: TrackingStatus,
    sequence_number: i64,
    snapshot_id: i64,
) -> ContentTreeNodeEntry {
    let mut entry = data_manifest_entry(path, 1, status);
    entry.tracking.snapshot_id = Some(snapshot_id);
    entry.tracking.sequence_number = Some(sequence_number);
    entry.tracking.file_sequence_number = Some(sequence_number);
    let added = match status {
        TrackingStatus::Added => files,
        _ => 0,
    };
    entry.manifest_info = Some(ManifestInfo {
        added_files_count: added,
        existing_files_count: files - added,
        ..entry.manifest_info.unwrap()
    });
    entry
}

/// `entry`, a carried-over leaf, with the commit by snapshot `snapshot_id` deleting `deleted`.
fn deleting(
    mut entry: ContentTreeNodeEntry,
    deleted: &[u32],
    snapshot_id: i64,
) -> ContentTreeNodeEntry {
    entry.manifest_info.as_mut().unwrap().dv = Some(mumbling_bitmap(deleted));
    entry.tracking.deleted_positions = Some(mumbling_bitmap(deleted));
    entry.tracking.modified_snapshot_id = Some(snapshot_id);
    entry
}

// === Building tables ===

/// An adaptiveMetadata table whose version 1 logs `a.parquet` and `b.parquet`, with a CRC at
/// version 1 when `with_crc`.
fn table_with_logged_files(with_crc: bool) -> (SyncEngine, Url) {
    let (engine, table_root) = setup_adaptive_metadata_table();
    commit_files(&engine, &table_root, &["a.parquet", "b.parquet"], &[]);
    if with_crc {
        latest(&engine, &table_root)
            .write_checksum(&engine)
            .unwrap();
    }
    (engine, table_root)
}

/// The root entries for the logged files of [`table_with_logged_files`] as of the next commit.
fn logged_files() -> Vec<ContentTreeNodeEntry> {
    [("a.parquet", 1), ("b.parquet", 1)]
        .map(|(path, size)| data(path, size, TrackingStatus::Existing, 1, 1))
        .to_vec()
}

fn latest(engine: &SyncEngine, table_root: &Url) -> SnapshotRef {
    Snapshot::builder_for(table_root.clone())
        .build(engine)
        .unwrap()
}

/// The root entries of one root manifest commit, and the path and entries of each leaf it writes.
type TreeCommit = (
    Vec<ContentTreeNodeEntry>,
    Vec<(&'static str, Vec<ContentTreeNodeEntry>)>,
);

/// Commits a root manifest file of `root` entries on the latest snapshot, after writing `leaves`.
/// Returns the post-commit snapshot.
fn commit_tree(
    engine: &SyncEngine,
    table_root: &Url,
    root: &[ContentTreeNodeEntry],
    leaves: &[(&str, Vec<ContentTreeNodeEntry>)],
) -> SnapshotRef {
    for (path, entries) in leaves {
        write_manifest(engine, table_root.join(path).unwrap(), entries);
    }
    let snapshot = latest(engine, table_root);
    let root_path = format!("metadata/root-v{}.parquet", snapshot.version() + 1);
    let root = write_manifest(engine, table_root.join(&root_path).unwrap(), root);
    snapshot
        .update_table(UpdateTableOperation::Write, "test", true)
        .build(engine, Box::new(FileSystemCommitter::new()))
        .unwrap()
        .with_root_manifest_file(root)
        .unwrap()
        .commit(engine)
        .unwrap()
        .unwrap_post_commit_snapshot()
}

/// Commits a transaction on the latest snapshot that only records a set transaction.
fn commit_metadata_only(engine: &SyncEngine, table_root: &Url) {
    latest(engine, table_root)
        .update_table(UpdateTableOperation::Write, "test", false)
        .build(engine, Box::new(FileSystemCommitter::new()))
        .unwrap()
        .with_transaction_id("app".to_string(), 1)
        .commit(engine)
        .unwrap()
        .unwrap_committed();
}

/// The CRC `write_checksum` would write for `snapshot`, without writing it.
fn crc_to_write(engine: &SyncEngine, snapshot: &Snapshot) -> Crc {
    let crc = snapshot
        .resolve_crc_for_write(engine, &Span::none())
        .unwrap();
    let crc = snapshot
        .complete_file_stats_from_manifest_trees(engine, crc)
        .unwrap();
    crc.as_ref().clone()
}

/// The file stats of `snapshot`'s live files, counted by a full scan.
fn scanned_file_stats(engine: &SyncEngine, snapshot: SnapshotRef) -> FileStats {
    let mut histogram = FileSizeHistogram::create_default();
    let (mut num_files, mut table_size_bytes) = (0, 0);
    for metadata in snapshot
        .scan_builder()
        .build()
        .unwrap()
        .scan_metadata(engine)
        .unwrap()
    {
        let (data, selection) = metadata.unwrap().scan_files.into_parts();
        let batch = ArrowEngineData::try_from_engine_data(data).unwrap();
        let sizes = batch.record_batch().column_by_name("size").unwrap();
        for (row, size) in sizes.as_primitive::<Int64Type>().iter().enumerate() {
            if selection.get(row).copied().unwrap_or(true) {
                let size = size.unwrap();
                num_files += 1;
                table_size_bytes += size;
                histogram.insert(size).unwrap();
            }
        }
    }
    FileStats::try_new(num_files, table_size_bytes, Some(histogram)).unwrap()
}

/// The CRC on disk at the latest version, read by a fresh snapshot.
fn read_latest_crc(engine: &SyncEngine, table_root: &Url) -> Crc {
    let snapshot = latest(engine, table_root);
    snapshot.crc_at_version().unwrap().as_ref().clone()
}

fn assert_checksum_write_unsupported(engine: &SyncEngine, snapshot: &SnapshotRef) {
    let error = snapshot.write_checksum(engine).unwrap_err();
    assert!(
        matches!(
            &error,
            crate::Error::Kernel(KernelError::ChecksumWriteUnsupported(_))
        ),
        "{error}"
    );
    let path = ParsedLogPath::new_crc(snapshot.table_root(), snapshot.version()).unwrap();
    let written = engine.storage_handler().head(&path.location);
    assert!(written.is_err(), "a CRC was written at {}", path.location);
}

// === Tests ===

#[test]
fn checksum_after_root_manifest_commit_counts_the_trees_files() {
    // GIVEN: a CRC at version 1 counting two logged 1-byte files, then a root manifest commit at
    // version 2 that keeps `a.parquet`, deletes `b.parquet`, and adds a file inline and two in a
    // new leaf.
    let (engine, table_root) = table_with_logged_files(true);
    let [a, _] = <[_; 2]>::try_from(logged_files()).unwrap();
    let root = [
        a,
        data("b.parquet", 1, TrackingStatus::Deleted, 1, 2),
        data("c.parquet", 300, TrackingStatus::Added, 2, 2),
        leaf("metadata/leaf-v2.parquet", 2, TrackingStatus::Added, 2, 2),
    ];
    let new_leaf = vec![leaf_data("d.parquet", 10_000), leaf_data("e.parquet", 20)];
    let post_commit = commit_tree(
        &engine,
        &table_root,
        &root,
        &[("metadata/leaf-v2.parquet", new_leaf)],
    );
    let from_hint = Snapshot::builder_for(table_root.clone())
        .with_snapshot_hint(post_commit.to_snapshot_hint().unwrap())
        .build(&engine)
        .unwrap();
    assert!(matches!(
        post_commit.crc_at_version().unwrap().file_stats_state,
        FileStatsState::PendingManifestTrees { .. }
    ));

    // WHEN: the CRC is resolved from the post-commit snapshot and from one rebuilt from its hint.
    let crc = crc_to_write(&engine, &post_commit);

    // THEN: both match, and the file stats equal those of a full scan of the live files.
    assert_eq!(crc_to_write(&engine, &from_hint), crc);
    assert_eq!(
        crc.file_stats(),
        Some(&scanned_file_stats(&engine, post_commit.clone()))
    );
    assert_eq!(crc.file_stats().unwrap().num_files(), 4);

    // WHEN: the post-commit snapshot writes the CRC, then the rebuilt one tries to.
    let (result, written) = post_commit.write_checksum(&engine).unwrap();
    assert_eq!(result, ChecksumWriteResult::Written);
    let (result, _) = from_hint.write_checksum(&engine).unwrap();

    // THEN: the CRC on disk is the resolved one, and the second write leaves it in place.
    assert_eq!(result, ChecksumWriteResult::AlreadyExists);
    assert_eq!(read_latest_crc(&engine, &table_root), crc);
    assert_eq!(written.crc_at_version().unwrap().as_ref(), &crc);
}

#[test]
fn post_commit_checksum_reuses_the_commits_checkpoint_action() {
    // GIVEN: a post-commit snapshot of a root manifest commit at version 2, whose commit file is
    // then deleted.
    let (engine, table_root) = table_with_logged_files(true);
    let mut root = logged_files();
    root.push(data("c.parquet", 300, TrackingStatus::Added, 2, 2));
    let post_commit = commit_tree(&engine, &table_root, &root, &[]);
    let commit = ParsedLogPath::new_commit(&table_root, 2).unwrap();
    engine.storage_handler().delete(&commit.location).unwrap();

    // WHEN: the snapshot writes its CRC.
    let (result, written) = post_commit.write_checksum(&engine).unwrap();

    // THEN: it counts the tree's files with the checkpoint action it already holds.
    assert_eq!(result, ChecksumWriteResult::Written);
    let stats = written.get_file_stats_if_present().unwrap();
    assert_eq!(stats.num_files(), 3);
}

#[rstest]
fn checksum_after_append_only_manifest_commits_counts_every_file(
    #[values(false, true)] checksum_every_commit: bool,
) {
    // GIVEN: a table with no files at version 0 and appends by root manifest commits: version 1
    // adds two files inline, version 2 adds a leaf of two files, version 3 spills the inline files
    // into a new leaf with one more file, and version 4 compacts both leaves into one and adds a
    // file inline. Moved files keep their entries and become `Existing`.
    let (engine, table_root) = setup_adaptive_metadata_table();
    if checksum_every_commit {
        latest(&engine, &table_root)
            .write_checksum(&engine)
            .unwrap();
    }
    let existing =
        |path, size, version| data(path, size, TrackingStatus::Existing, version, version);
    let added = |path, size, version| data(path, size, TrackingStatus::Added, version, version);
    let added_leaf = |path, added_files: i32, existing_files: i32, version| {
        let mut entry = leaf(path, added_files, TrackingStatus::Added, version, version);
        let info = entry.manifest_info.as_mut().unwrap();
        (info.added_files_count, info.existing_files_count) = (added_files, existing_files);
        entry
    };
    let (l2, l3, l4) = (
        "metadata/leaf-v2.parquet",
        "metadata/leaf-v3.parquet",
        "metadata/leaf-v4.parquet",
    );
    let commits: Vec<TreeCommit> = vec![
        (
            vec![added("a.parquet", 100, 1), added("b.parquet", 200, 1)],
            vec![],
        ),
        (
            vec![
                existing("a.parquet", 100, 1),
                existing("b.parquet", 200, 1),
                added_leaf(l2, 2, 0, 2),
            ],
            vec![(
                l2,
                vec![leaf_data("c.parquet", 10), leaf_data("d.parquet", 20)],
            )],
        ),
        (
            vec![
                leaf(l2, 2, TrackingStatus::Existing, 2, 2),
                added_leaf(l3, 1, 2, 3),
            ],
            vec![(
                l3,
                vec![
                    existing("a.parquet", 100, 1),
                    existing("b.parquet", 200, 1),
                    leaf_data("e.parquet", 30),
                ],
            )],
        ),
        (
            vec![
                leaf(l2, 2, TrackingStatus::Deleted, 2, 4),
                added_leaf(l4, 0, 5, 4),
                added("f.parquet", 40, 4),
            ],
            vec![(
                l4,
                vec![
                    existing("a.parquet", 100, 1),
                    existing("b.parquet", 200, 1),
                    existing("c.parquet", 10, 2),
                    existing("d.parquet", 20, 2),
                    existing("e.parquet", 30, 3),
                ],
            )],
        ),
    ];
    for (root, leaves) in &commits {
        let snapshot = commit_tree(&engine, &table_root, root, leaves);
        if checksum_every_commit {
            // WHEN/THEN: each manifest commit's checksum matches a full scan.
            let (result, written) = snapshot.write_checksum(&engine).unwrap();
            assert_eq!(result, ChecksumWriteResult::Written);
            let expected = scanned_file_stats(&engine, snapshot.clone());
            assert_eq!(written.get_file_stats_if_present(), Some(expected));
        }
    }

    // WHEN: the latest snapshot, loaded fresh, writes its checksum, or finds it written.
    let fresh = latest(&engine, &table_root);
    let (_, written) = fresh.write_checksum(&engine).unwrap();

    // THEN: it counts all six files, matching a full scan.
    let expected = scanned_file_stats(&engine, fresh);
    assert_eq!(expected.num_files(), 6);
    assert_eq!(written.get_file_stats_if_present(), Some(expected));
}

#[rstest]
fn checksum_after_manifest_commit_chain_counts_every_tree(
    #[values(false, true)] metadata_only_commit_between: bool,
    #[values(false, true)] reload: bool,
) {
    // GIVEN: a CRC at version 1, a root manifest commit at version 2 adding a leaf of three files,
    // optionally a commit without file actions, and a root manifest commit that deletes a logged
    // file and the leaf's second file and adds a file inline.
    let (engine, table_root) = table_with_logged_files(true);
    let leaf_path = "metadata/leaf-v2.parquet";
    let files = vec![
        leaf_data("x0.parquet", 10),
        leaf_data("x1.parquet", 20),
        leaf_data("x2.parquet", 30),
    ];
    let mut root = logged_files();
    root.push(leaf(leaf_path, 3, TrackingStatus::Added, 2, 2));
    commit_tree(&engine, &table_root, &root, &[(leaf_path, files)]);
    if metadata_only_commit_between {
        commit_metadata_only(&engine, &table_root);
    }
    let version = version_as_i64(latest(&engine, &table_root).version() + 1).unwrap();
    let [a, _] = <[_; 2]>::try_from(logged_files()).unwrap();
    let root = [
        a,
        data("b.parquet", 1, TrackingStatus::Deleted, 1, version),
        deleting(
            leaf(leaf_path, 3, TrackingStatus::Existing, 2, 2),
            &[1],
            version,
        ),
        data("y.parquet", 40, TrackingStatus::Added, version, version),
    ];
    let post_commit = commit_tree(&engine, &table_root, &root, &[]);
    let snapshot = match reload {
        true => latest(&engine, &table_root),
        false => post_commit,
    };

    // WHEN: the snapshot writes its CRC.
    let (result, written) = snapshot.write_checksum(&engine).unwrap();

    // THEN: the file stats equal those of a full scan of the live files.
    assert_eq!(result, ChecksumWriteResult::Written);
    let expected = scanned_file_stats(&engine, snapshot.clone());
    assert_eq!(expected.num_files(), 4);
    assert_eq!(written.get_file_stats_if_present(), Some(expected));
}

#[test]
fn checksum_counts_leaf_removes_of_carried_and_deleted_leaves() {
    // GIVEN: a CRC at version 1, a root manifest commit at version 2 adding a leaf of three
    // files, one at version 3 deleting the leaf's first file, and one at version 4 compacting the
    // leaf: it marks the leaf `Deleted` with its MDV unchanged, deletes the second file, and moves
    // the third into a new leaf.
    let (engine, table_root) = table_with_logged_files(true);
    let leaf_path = "metadata/leaf-v2.parquet";
    let files = vec![
        leaf_data("x0.parquet", 10),
        leaf_data("x1.parquet", 20),
        leaf_data("x2.parquet", 30),
    ];
    let with_leaf = |leaf_entry| {
        let mut root = logged_files();
        root.push(leaf_entry);
        root
    };
    let added = leaf(leaf_path, 3, TrackingStatus::Added, 2, 2);
    commit_tree(
        &engine,
        &table_root,
        &with_leaf(added),
        &[(leaf_path, files)],
    );
    let carried = leaf(leaf_path, 3, TrackingStatus::Existing, 2, 2);
    commit_tree(
        &engine,
        &table_root,
        &with_leaf(deleting(carried, &[0], 3)),
        &[],
    );
    let mut deleted = deleting(leaf(leaf_path, 3, TrackingStatus::Deleted, 2, 4), &[1], 4);
    deleted.manifest_info.as_mut().unwrap().dv = Some(mumbling_bitmap(&[0]));
    let compacted_path = "metadata/leaf-v4.parquet";
    let mut compacted = leaf(compacted_path, 1, TrackingStatus::Added, 4, 4);
    let info = compacted.manifest_info.as_mut().unwrap();
    (info.added_files_count, info.existing_files_count) = (0, 1);
    let mut moved = data("x2.parquet", 30, TrackingStatus::Existing, 2, 2);
    moved.tracking.first_row_id = Some(2);
    let mut root = with_leaf(deleted);
    root.push(compacted);
    let snapshot = commit_tree(
        &engine,
        &table_root,
        &root,
        &[(compacted_path, vec![moved])],
    );

    // WHEN: the snapshot writes its CRC.
    let (result, written) = snapshot.write_checksum(&engine).unwrap();

    // THEN: the two logged files and the moved file remain, matching a full scan.
    assert_eq!(result, ChecksumWriteResult::Written);
    let expected = scanned_file_stats(&engine, snapshot.clone());
    assert_eq!(expected.num_files(), 3);
    assert_eq!(written.get_file_stats_if_present(), Some(expected));
}

/// Writes the commit at `version`: a `commitInfo` with a `WRITE` operation and the
/// `lastManifestCommit` `pointer`, then `actions` (one JSON action each).
fn write_log_commit(
    engine: &SyncEngine,
    table_root: &Url,
    version: Version,
    pointer: LastManifestCommit,
    actions: &[String],
) {
    // Later than the In-Commit Timestamps of the commits kernel wrote before it.
    let timestamp = i64::MAX / 2 + version_as_i64(version).unwrap();
    let commit_info = serde_json::json!({ "commitInfo": {
        "timestamp": timestamp,
        "inCommitTimestamp": timestamp,
        "operation": "WRITE",
        "lastManifestCommit": pointer,
    } });
    let lines: Vec<_> = std::iter::once(commit_info.to_string())
        .chain(actions.iter().cloned())
        .collect();
    write_commit(engine, table_root, version, parse_json_batch(lines.into())).unwrap();
}

/// A JSON `add` action for a 1-byte file at `path`.
fn add_line(path: &str) -> String {
    serde_json::json!({ "add": {
        "path": path, "partitionValues": {}, "size": 1, "modificationTime": 0, "dataChange": true,
    } })
    .to_string()
}

/// A JSON `checkpoint` action at `version` whose content root, at `content_root_version`, is a
/// root manifest that is never read.
fn checkpoint_line_at(snapshot: &Snapshot, version: Version, content_root_version: i64) -> String {
    let config = snapshot.table_configuration();
    let version = version_as_i64(version).unwrap();
    let root = ContentRoot::new(
        "metadata/unread.parquet".to_string(),
        1,
        content_root_version,
    );
    checkpoint_line(&CheckpointAction::new(
        version,
        root,
        config.protocol().clone(),
        config.metadata().clone(),
        vec![],
        vec![],
    ))
}

#[rstest]
#[case::log_file_actions_between_manifest_commits(&[
    (Some(2), vec![]),
    (None, vec![add_line("c.parquet")]),
    (Some(4), vec![]),
])]
#[case::manifest_commit_with_file_actions(&[(Some(2), vec![add_line("c.parquet")])])]
#[case::manifest_commit_with_older_content_root(&[(Some(1), vec![])])]
#[case::log_file_actions_after_manifest_commit(&[
    (Some(2), vec![]),
    (None, vec![add_line("c.parquet")]),
])]
fn checksum_refuses_commits_the_trees_cannot_count(#[case] commits: &[(Option<i64>, Vec<String>)]) {
    // GIVEN: a CRC at version 1, then commits from version 2 on. A commit with a content root
    // version is a manifest commit with that content root, never read.
    let (engine, table_root) = table_with_logged_files(true);
    let mut pointer = None;
    for (version, (content_root_version, actions)) in (2..).zip(commits) {
        let mut actions = actions.clone();
        if let Some(content_root_version) = *content_root_version {
            let snapshot = latest(&engine, &table_root);
            actions.push(checkpoint_line_at(&snapshot, version, content_root_version));
            let version = version_as_i64(version).unwrap();
            pointer = Some(LastManifestCommit::new(version, content_root_version).unwrap());
        }
        write_log_commit(
            &engine,
            &table_root,
            version,
            pointer.clone().unwrap(),
            &actions,
        );
    }

    // WHEN/THEN: the checksum cannot be counted, so none is written.
    assert_checksum_write_unsupported(&engine, &latest(&engine, &table_root));
}

#[test]
fn checksum_refuses_tree_with_an_entry_of_an_earlier_commit() {
    // GIVEN: a root manifest commit at version 2 whose tree still marks a version 1 file `Added`.
    let (engine, table_root) = table_with_logged_files(true);
    let mut root = logged_files();
    root[0].tracking.status = TrackingStatus::Added;
    let post_commit = commit_tree(&engine, &table_root, &root, &[]);

    // WHEN/THEN: the tree does not describe only version 2, so no checksum is written.
    assert_checksum_write_unsupported(&engine, &post_commit);
}

/// The root of a tree that drops `b.parquet` without a `Deleted` entry.
fn dropping_a_file() -> Vec<ContentTreeNodeEntry> {
    logged_files()[..1].to_vec()
}

/// The root of a tree that updates `a.parquet`'s deletion vector without the `Replaced` entry for
/// its old one.
fn modifying_without_replaced_entry() -> Vec<ContentTreeNodeEntry> {
    let mut root = logged_files();
    root[0].tracking.status = TrackingStatus::Modified;
    root[0].tracking.modified_snapshot_id = Some(2);
    root[0].deletion_vector = Some(test_dv_info());
    root
}

#[rstest]
#[case::file_dropped_without_deleted_entry(dropping_a_file())]
#[case::modified_entry_without_replaced_entry(modifying_without_replaced_entry())]
fn checksum_refuses_counts_that_disagree_with_the_tree(#[case] root: Vec<ContentTreeNodeEntry>) {
    // GIVEN: a root manifest commit at version 2 whose changes do not account for its live files.
    let (engine, table_root) = table_with_logged_files(true);
    let post_commit = commit_tree(&engine, &table_root, &root, &[]);

    // WHEN/THEN: the counted files disagree with the tree's live files, so no checksum is written.
    assert_checksum_write_unsupported(&engine, &post_commit);
}

#[test]
fn checksum_refuses_manifest_commit_after_uncounted_log_file_actions() {
    // GIVEN: logged files at version 1 with no CRC, then a root manifest commit at version 2.
    let (engine, table_root) = table_with_logged_files(false);
    commit_tree(&engine, &table_root, &logged_files(), &[]);

    // WHEN/THEN: replay from version 0 would count the logged files, which the tree also holds,
    // so no checksum is written.
    assert_checksum_write_unsupported(&engine, &latest(&engine, &table_root));
}

#[test]
fn crc_at_manifest_commit_serves_later_commits() {
    // GIVEN: a root manifest commit at version 2 with its CRC written, then a log commit adding
    // a file.
    let (engine, table_root) = table_with_logged_files(true);
    let mut root = logged_files();
    root.push(data("c.parquet", 300, TrackingStatus::Added, 2, 2));
    commit_tree(&engine, &table_root, &root, &[])
        .write_checksum(&engine)
        .unwrap();
    commit_files(&engine, &table_root, &["d.parquet"], &[]);

    // WHEN: the latest snapshot writes its CRC.
    let snapshot = latest(&engine, &table_root);
    let (_, written) = snapshot.write_checksum(&engine).unwrap();

    // THEN: it counts the tree's files from the CRC at version 2 and the logged file.
    let expected = scanned_file_stats(&engine, snapshot);
    assert_eq!(expected.num_files(), 4);
    assert_eq!(written.get_file_stats_if_present(), Some(expected));
}
