//! Commit races between a losing transaction T and its winners, on real tables in temporary
//! directories.
//!
//! Each test stages T, commits the winners, and commits T to get a conflicted transaction. Then
//! `detect` checks T against the winners. Most tests have T delete partition `a` and declare the
//! files it read, with the winner writing first. Some have T update a deletion vector instead.
//! The helpers at the top build the tables and stage T. Tests that need another shape of T stage
//! it inline.

use delta_kernel::schema::{StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::transaction::{Reads, Transaction};

use super::*;

fn partition_a() -> PredicateRef {
    Arc::new(Expression::column(["part"]).eq(lit("a")))
}

/// Starts a DELETE of partition `a` on `snapshot`. The transaction removes the files that the scan
/// returns, and declares them as its reads.
fn delete_partition_a(snapshot: &SnapshotRef, engine: &TestEngine) -> Transaction {
    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    stage_partition_a(&mut txn, snapshot, engine);
    // The DELETE copies no row, so it keeps the row IDs of the rows that it doesn't remove.
    txn.ack_row_tracking_preservation();
    txn
}

/// Removes the partition-`a` files of `snapshot` and declares them as the files that T read.
fn stage_partition_a(txn: &mut Transaction, snapshot: &SnapshotRef, engine: &TestEngine) {
    let predicate = partition_a();
    let read_files = scan_paths(snapshot, Some(predicate.clone()));
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(Some(predicate))
        .build()
        .unwrap();
    for metadata in scan.scan_metadata(engine).unwrap() {
        txn.remove_files(metadata.unwrap().scan_files);
    }
    let files = ReadFiles::from_scan(&scan, read_files).unwrap();
    txn.set_reads(Reads::new(ReadScope::Files(files))).unwrap();
}

fn commit_expecting_conflict(txn: Transaction, engine: &TestEngine) -> ConflictedTransaction {
    txn.commit(engine).unwrap().unwrap_conflicted()
}

/// Runs conflict detection for `conflicted` against `winners` on the sync plan executor.
fn detect(
    conflicted: &ConflictedTransaction,
    winners: &WinningCommits,
) -> KernelResult<ConflictDetection> {
    detect_conflicts(&SyncPlanExecutor::default(), conflicted, winners)
}

/// The physical name of the logical column `name` of the table at `url` at `version`.
fn physical_name_of(url: &Url, version: Version, name: &str) -> String {
    snapshot_at(url, version)
        .schema()
        .field(name)
        .unwrap()
        .physical_name(ColumnMappingMode::Name)
        .to_string()
}

/// A name-mode column-mapping table partitioned by `part`, with one file in partition `a` and one
/// in partition `b` at version 1.
fn name_mode_table() -> (Url, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap();
    let engine = test_engine();
    create_table(
        url.as_str(),
        schema_ref! { nullable "id": INTEGER, nullable "part": STRING },
        "Test/1.0",
        true,
    )
    .with_data_layout(DataLayout::partitioned(["part"]))
    .with_table_properties([("delta.columnMapping.mode", "name")])
    .build(&engine, Box::new(FileSystemCommitter::new()))
    .unwrap()
    .commit(&engine)
    .unwrap()
    .unwrap_committed();
    let physical = physical_name_of(&url, 0, "part");
    let files = [
        ("part=a/file-a.parquet", "a"),
        ("part=b/file-b.parquet", "b"),
    ];
    assert_eq!(commit_adds(&url, &physical, &files), 1);
    (url, dir)
}

#[test]
fn scan_scope_on_name_mode_table_conflicts_with_append_to_read_partition() {
    let (url, _dir) = name_mode_table();
    let engine = test_engine();
    let loser = delete_partition_a(&snapshot_at(&url, 1), &engine);
    // The winner appends to partition `a` under its physical partition column name.
    let physical = physical_name_of(&url, 1, "part");
    assert_eq!(commit_adds(&url, &physical, &[("added.parquet", "a")]), 2);
    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();

    let detection = detect(&conflicted, &winners).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 2,
        operation: Some("WRITE".into()),
        kind: ConflictKind::Occ(OccCheck::ReadAppend),
    });
    assert_eq!(detection, expected);
}

#[test]
fn read_files_with_a_partition_schema_that_differs_from_the_table_fail_set_reads() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let mut loser = delete_partition_a(&snapshot_at(&url, 1), &engine);
    let other = schema_ref! { nullable "other": STRING };
    let files = ReadFiles::new(vec![], other, 1, url.clone());
    assert_result_error_with_message(
        loser.set_reads(Reads::new(ReadScope::Files(files))),
        "partition columns of the read files do not match",
    );
}

/// The partition schema of a name-mode table, keyed by the physical name of `part`.
fn physical_part_schema(url: &Url) -> SchemaRef {
    let physical = physical_name_of(url, 1, "part");
    Arc::new(StructType::try_new([StructField::nullable(physical, DataType::STRING)]).unwrap())
}

#[test]
fn partition_predicate_on_the_logical_name_of_a_name_mode_table_is_rejected() {
    let (url, _dir) = name_mode_table();
    let engine = test_engine();
    let physical_schema = physical_part_schema(&url);
    let mut loser = delete_partition_a(&snapshot_at(&url, 1), &engine);
    // The predicate names the logical column `part`, which the table stores as its physical name.
    let read_paths = scan_paths(&snapshot_at(&url, 1), Some(partition_a()));
    let read_files = ReadFiles::new(read_paths, physical_schema, 1, url.clone())
        .with_partition_predicate(partition_a());
    assert_result_error_with_message(
        loser.set_reads(Reads::new(ReadScope::Files(read_files))),
        "is not a partition column",
    );
}

#[test]
fn scan_scope_on_name_mode_table_ignores_append_to_another_partition() {
    let (url, _dir) = name_mode_table();
    let engine = test_engine();
    let loser = delete_partition_a(&snapshot_at(&url, 1), &engine);
    let physical = physical_part_schema(&url);
    let physical_name = physical.field_names().next().unwrap().to_string();
    assert_eq!(
        commit_adds(&url, &physical_name, &[("added.parquet", "b")]),
        2
    );
    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();

    let detection = detect(&conflicted, &winners).unwrap();
    let ConflictDetection::NoConflict(no_conflict) = detection else {
        panic!("expected no conflict, got {detection:?}");
    };
    assert_eq!(no_conflict.version, winners.end_version());
}

#[test]
fn rebased_transaction_that_declares_the_reads_of_its_first_scan_fails_set_reads() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let first_snapshot = snapshot_at(&url, 1);
    let loser = delete_partition_a(&first_snapshot, &engine);
    let first_reads = ReadFiles::from_scan(
        &first_snapshot
            .clone()
            .scan_builder()
            .with_predicate(Some(partition_a()))
            .build()
            .unwrap(),
        scan_paths(&first_snapshot, Some(partition_a())),
    )
    .unwrap();
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner.parquet", "b")]),
        2
    );
    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    assert!(matches!(
        detect(&conflicted, &winners).unwrap(),
        ConflictDetection::NoConflict(_)
    ));

    let mut rebased = conflicted.get_rebaseable(&engine, &winners).unwrap();
    assert_result_error_with_message(
        rebased.set_reads(Reads::new(ReadScope::Files(first_reads))),
        "a scan of version 1",
    );
}

#[test]
fn non_conflicting_winner_is_rebased_and_loser_commits() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let loser = delete_partition_a(&snapshot_at(&url, 1), &engine);
    // The winner appends to partition `b`, which the loser didn't read.
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner.parquet", "b")]),
        2
    );
    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();

    let detection = detect(&conflicted, &winners).unwrap();
    let ConflictDetection::NoConflict(no_conflict) = detection else {
        panic!("expected no conflict, got {detection:?}");
    };
    assert_eq!(no_conflict.version, winners.end_version());

    let mut rebased = conflicted.get_rebaseable(&engine, &winners).unwrap();
    let latest = rebased.read_snapshot().unwrap().clone();
    assert_eq!(latest.version(), 2);
    stage_partition_a(&mut rebased, &latest, &engine);
    rebased.ack_row_tracking_preservation();
    let committed = rebased.commit(&engine).unwrap().unwrap_committed();
    assert_eq!(committed.commit_version(), 3);

    let remaining = scan_paths(&snapshot_at(&url, 3), None);
    assert!(remaining.iter().all(|path| !path.starts_with("part=a/")));
    assert!(remaining.iter().any(|path| path == "part=b/winner.parquet"));
}

#[test]
fn winner_that_appends_to_read_partition_conflicts() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let loser = delete_partition_a(&snapshot_at(&url, 1), &engine);
    // The winner appends to partition `a`, which the loser read.
    assert_eq!(
        commit_adds(&url, "part", &[("part=a/winner.parquet", "a")]),
        2
    );
    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();

    let detection = detect(&conflicted, &winners).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 2,
        operation: Some("WRITE".into()),
        kind: ConflictKind::Occ(OccCheck::ReadAppend),
    });
    assert_eq!(detection, expected);
}
