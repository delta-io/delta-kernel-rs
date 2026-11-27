//! Conflict detection with winners from real tables. Each T is staged on the table at its read
//! version, and its conflict view comes from a real conflict.

use ::test_utils::{AddFilePartitionKeyModify, modify_add_file_partition_keys, replace_column};
use rstest::rstest;

use super::*;
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::expressions::MapToStructOptions;
use crate::scan::state::ScanFile as ScanStateFile;
use crate::table_features::ColumnMappingMode;
use crate::transaction::create_table::create_table;
use crate::transaction::data_layout::DataLayout;
use crate::transaction::declarative::test_utils::stage_removes;
use crate::transaction::occ::ConflictKind::Occ;
use crate::transaction::occ::detect_conflicts;
use crate::transaction::{CommitResult, Declarative, FILE_ID_SCHEMA, Reads, UpdateTableOperation};
use crate::unit_test_utils::{copy_test_table, nullable_add_file, one_record_stats};
use crate::{Snapshot, SnapshotRef};

// === Table and commit helpers ===

/// Creates a table partitioned by `part`, with row tracking and in-commit timestamps. At version 1,
/// it has one file in partition `a` and one in partition `b`.
fn kernel_table() -> (String, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap().to_string();
    let engine = SyncEngine::new();
    create_table(
        &url,
        schema_ref! { nullable "id": INTEGER, nullable "part": STRING },
        "Test/1.0",
        true,
    )
    .with_data_layout(DataLayout::partitioned(["part"]))
    .with_table_properties([
        ("delta.enableRowTracking", "true"),
        ("delta.enableInCommitTimestamps", "true"),
    ])
    .build(&engine, Box::new(FileSystemCommitter::new()))
    .unwrap()
    .commit(&engine)
    .unwrap()
    .unwrap_committed();
    let files = [
        ("part=a/file-a.parquet", "a"),
        ("part=b/file-b.parquet", "b"),
    ];
    let version = commit_adds(&url, "part", &files);
    assert_eq!(version, 1);
    (url, dir)
}

/// Creates a table partitioned by the TIMESTAMP column `ts`. Its create commit is version 0.
fn timestamp_partitioned_table() -> (String, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap().to_string();
    let engine = SyncEngine::new();
    create_table(
        &url,
        schema_ref! { nullable "id": INTEGER, nullable "ts": TIMESTAMP },
        "Test/1.0",
        true,
    )
    .with_data_layout(DataLayout::partitioned(["ts"]))
    .build(&engine, Box::new(FileSystemCommitter::new()))
    .unwrap()
    .commit(&engine)
    .unwrap()
    .unwrap_committed();
    (url, dir)
}

/// Commits a Kernel WRITE that adds `files` to the latest version of the table at `url`.
///
/// Each file is a `(path, value)` pair, and `value` is its value of partition column `key`.
fn commit_adds(url: &str, key: &str, files: &[(&str, &str)]) -> Version {
    let engine = SyncEngine::new();
    let snapshot = Snapshot::builder_for(url).build(&engine).unwrap();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    for (path, value) in files {
        let batch = nullable_add_file(path);
        let batch = replace_column(&batch, "stats", one_record_stats(&batch));
        let batch = modify_add_file_partition_keys(
            batch,
            &[AddFilePartitionKeyModify::Insert {
                key,
                value: Some(value),
            }],
        );
        txn.add_files(Box::new(ArrowEngineData::new(batch)));
    }
    txn.commit(&engine)
        .unwrap()
        .unwrap_committed()
        .commit_version()
}

// === Read-side helpers ===

fn snapshot_at(url: &str, version: Version) -> SnapshotRef {
    Snapshot::builder_for(url)
        .at_version(version)
        .build(&SyncEngine::new())
        .unwrap()
}

/// The `path` values that a scan of `snapshot` returns for `predicate`, as written in the log.
fn scan_paths(snapshot: &SnapshotRef, predicate: Option<PredicateRef>) -> Vec<String> {
    let engine = SyncEngine::new();
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(predicate)
        .build()
        .unwrap();
    let mut paths = Vec::new();
    for metadata in scan.scan_metadata(&engine).unwrap() {
        paths = metadata
            .unwrap()
            .visit_scan_files(paths, |paths: &mut Vec<String>, file: ScanStateFile| {
                paths.push(file.path)
            })
            .unwrap();
    }
    paths
}

/// Stages T on the table at `url`, at `read_version`, and returns its first conflict with the
/// winners after `read_version`.
///
/// T has `operation` and `data_change`. It reads and removes the files in `files` under
/// `predicate`, and its scans read offset-less TIMESTAMP partitions with `partition_value_options`.
/// Its winners must already be in the log.
fn detect_in_table(
    url: &str,
    read_version: Version,
    operation: UpdateTableOperation,
    data_change: bool,
    predicate: Option<PredicateRef>,
    files: &[&str],
    partition_value_options: MapToStructOptions,
) -> crate::Result<Option<Conflict>> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = snapshot_at(url, read_version)
        .update_table(operation, "Test/1.0", data_change)
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;

    let read_files = PlanBuilder::values(
        FILE_ID_SCHEMA.clone(),
        Vec::from_iter(files.iter().map(|&path| vec![path.into()])),
    )?
    .build()?;
    txn.reads(Reads {
        predicate,
        files: Some(executor.execute_and_retain("read_files", read_files)?),
        whole_table: false,
        partition_value_options,
    });
    stage_removes(&mut txn, &executor, files)?;
    txn.ack_row_tracking_preservation();

    // The winners at `read_version + 1` are already in the log, so the commit conflicts.
    let CommitResult::Conflicted(conflicted) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a conflicted commit").into());
    };
    Ok(detect_conflicts(&conflicted, &executor)?)
}

// === Kernel-written winners ===

#[test]
fn kernel_row_tracking_winners_report_their_marks_and_timestamps() {
    // Both winners append to partition `b`, so T passes. Each winner's facts carry its row ID
    // high-water mark, and the in-commit timestamp that the snapshot at that version reports.
    let (url, _dir) = kernel_table();
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner-1.parquet", "b")]),
        2
    );
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner-2.parquet", "b")]),
        3
    );
    // T deletes partition `a` at version 1.
    let detected = detect_in_table(
        &url,
        1,
        UpdateTableOperation::Delete,
        true,
        Some(equals("part", "a")),
        &["part=a/file-a.parquet"],
        MapToStructOptions::default(),
    )
    .unwrap();
    assert_eq!(detected, None);
    let winners = try_winner_facts(&winners_after(&url, 1)).unwrap();
    let engine = SyncEngine::new();
    assert_eq!(Vec::from_iter(winners.iter().map(|w| w.version)), [2, 3]);
    // Version 1 ends at mark 1. Each winner adds one row, so the marks rise to 2 and 3.
    assert_eq!(
        Vec::from_iter(winners.iter().map(|w| w.row_id_high_water_mark().unwrap())),
        [Some(2), Some(3)]
    );
    for winner in &winners {
        let snapshot = snapshot_at(&url, winner.version);
        assert_eq!(winner.operation.as_deref(), Some("WRITE"));
        // `commit_adds` doesn't call `with_blind_append`.
        assert_ne!(winner.is_blind_append, Some(true));
        assert_eq!(
            winner.in_commit_timestamp,
            Some(snapshot.reader().get_timestamp(&engine).unwrap())
        );
    }
}

#[rstest]
#[case::predicate_on_logical_name_matches(
    "x",
    conflict(1, Some("WRITE"), Occ(OccCheck::ReadAppend))
)]
#[case::other_partition_value_passes("y", None)]
fn kernel_append_matches_logical_partition_column(
    #[case] predicate_value: &str,
    #[case] expected: Option<Conflict>,
) {
    // `partition_cm/name` uses name-mode column mapping, so the partition column has a physical
    // name. The winner adds a file under that name, and T's predicate uses the logical name.
    let (url, _dir) = copy_test_table("partition_cm/name").unwrap();
    let url = url.as_str();
    let snapshot = snapshot_at(url, 0);
    let physical = snapshot
        .schema()
        .field("category")
        .unwrap()
        .physical_name(ColumnMappingMode::Name)
        .to_string();
    commit_adds(url, &physical, &[("added.parquet", "x")]);
    let detected = detect_in_table(
        url,
        0,
        UpdateTableOperation::Delete,
        true,
        Some(equals("category", predicate_value)),
        &[],
        MapToStructOptions::default(),
    )
    .unwrap();
    assert_eq!(detected, expected);
}

#[rstest]
#[case::zone_match_conflicts(
    Some("America/Los_Angeles"),
    "2024-01-01T16:00:00Z",
    conflict(1, Some("WRITE"), Occ(OccCheck::ReadAppend))
)]
#[case::utc_match_passes_in_a_non_utc_zone(
    Some("America/Los_Angeles"),
    "2024-01-01T08:00:00Z",
    None
)]
#[case::utc_match_conflicts_by_default(
    None,
    "2024-01-01T08:00:00Z",
    conflict(1, Some("WRITE"), Occ(OccCheck::ReadAppend))
)]
#[case::zone_match_passes_by_default(None, "2024-01-01T16:00:00Z", None)]
fn offset_less_timestamp_partition_matches_in_the_read_zone(
    #[case] zone: Option<&str>,
    #[case] predicate_instant: &str,
    #[case] expected: Option<Conflict>,
) {
    // The winner's partition value has no offset. It is 08:00 UTC, or 16:00 UTC in
    // America/Los_Angeles, so only the zone of T's read decides whether the predicate matches.
    let (url, _dir) = timestamp_partitioned_table();
    let url = url.as_str();
    commit_adds(url, "ts", &[("winner.parquet", "2024-01-01 08:00:00")]);
    let partition_value_options = match zone {
        Some(zone) => MapToStructOptions::default().with_timestamp_timezone(zone),
        None => MapToStructOptions::default(),
    };
    let predicate = equals(
        "ts",
        PrimitiveType::Timestamp
            .parse_scalar(predicate_instant)
            .unwrap(),
    );
    let detected = detect_in_table(
        url,
        0,
        UpdateTableOperation::Delete,
        true,
        Some(predicate),
        &[],
        partition_value_options,
    )
    .unwrap();
    assert_eq!(detected, expected);
}

// === Fixture-table winners ===

// A DV update removes a file and adds it back with the same path. The re-added file is a non-blind
// add, so a DELETE conflicts on the add. An OPTIMIZE drops to SnapshotIsolation, so only the
// removal conflicts.
#[rstest]
#[case::dv_update_with_commit_info_removes_read_file_for_optimize(
    "table-with-dv-small",
    0,
    UpdateTableOperation::Optimize,
    false,
    conflict(1, Some("DELETE"), Occ(OccCheck::ReadDelete))
)]
#[case::dv_update_with_commit_info_appends_for_delete(
    "table-with-dv-small",
    0,
    UpdateTableOperation::Delete,
    true,
    conflict(1, Some("DELETE"), Occ(OccCheck::ReadAppend))
)]
// Version 3 is an OPTIMIZE with `dataChange=false`. It removes both files that T read at version 2.
// Delta Spark's read-delete check does not depend on `dataChange`, and an OPTIMIZE loser skips the
// add check.
#[case::optimize_removes_read_files_under_snapshot_isolation(
    "cdf-table-with-cdc-and-dvs",
    2,
    UpdateTableOperation::Optimize,
    false,
    conflict(3, Some("OPTIMIZE"), Occ(OccCheck::ReadDelete))
)]
// Each winner has only `commitInfo` and `cdc` actions. Delta Spark does not count `cdc` as an add
// or a remove.
#[case::cdc_only_winners_pass("cdf-table-update-ops", 0, UpdateTableOperation::Delete, true, None)]
fn fixture_loser_that_read_every_file(
    #[case] table: &str,
    #[case] read_version: Version,
    #[case] operation: UpdateTableOperation,
    #[case] data_change: bool,
    #[case] expected: Option<Conflict>,
) {
    let (url, _tmp) = copy_test_table(table).unwrap();
    let paths = scan_paths(&snapshot_at(url.as_str(), read_version), None);
    let read = Vec::from_iter(paths.iter().map(String::as_str));
    let detected = detect_in_table(
        url.as_str(),
        read_version,
        operation,
        data_change,
        None,
        &read,
        MapToStructOptions::default(),
    )
    .unwrap();
    assert_eq!(detected, expected);
}

#[test]
fn cdc_only_winners_keep_their_operations() {
    let (url, _tmp) = copy_test_table("cdf-table-update-ops").unwrap();
    let winners = try_winner_facts(&winners_after(url.as_str(), 0)).unwrap();
    let operations = Vec::from_iter(winners.iter().map(|w| w.operation.as_deref()));
    assert_eq!(operations, [Some("Manual Update"), Some("Manual Update")]);
    assert!(winners.iter().all(|w| w.is_blind_append != Some(true)));
}
