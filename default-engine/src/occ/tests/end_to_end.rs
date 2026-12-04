//! Commit races between a losing transaction T and its winners, on real tables in temporary
//! directories.
//!
//! Each test stages T, commits the winners, and commits T to get a conflicted transaction. Then
//! `detect` checks T against the winners. Most tests have T delete partition `a` and declare the
//! files it read, with the winner writing first. Some have T update a deletion vector instead.
//! The helpers at the top build the tables and stage T. Tests that need another shape of T stage
//! it inline.

use std::collections::HashMap;

use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::scan::PartitionValuesOptions;
use delta_kernel::schema::{StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::transaction::{Reads, Transaction};
use rstest::rstest;

use super::*;
use crate::occ::ConflictKind::Occ;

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

/// A blind append of one file in partition `part=value`, staged on `snapshot`.
fn blind_append(
    snapshot: &SnapshotRef,
    engine: &TestEngine,
    path: &str,
    value: &str,
) -> Transaction {
    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .with_blind_append()
        .build(engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let add_files =
        create_add_files_metadata(txn.add_files_schema(), vec![(path, 1, 0, Some(1))]).unwrap();
    let batch = modify_add_file_partition_keys(
        into_record_batch(add_files),
        &[AddFilePartitionKeyModify::Insert {
            key: "part",
            value: Some(value),
        }],
    );
    txn.add_files(Box::new(ArrowEngineData::new(batch)));
    txn
}

/// T adds a file under the path of an existing file, with no remove and no declared reads. A
/// winner removes that file, so the add counts as a remove for delete-delete.
#[test]
fn re_added_file_conflicts_with_a_winner_remove_of_the_same_path() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    let mut loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", false)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let add_files = create_add_files_metadata(
        loser.add_files_schema(),
        vec![("part=a/file-a.parquet", 1, 0, Some(1))],
    )
    .unwrap();
    let batch = modify_add_file_partition_keys(
        into_record_batch(add_files),
        &[AddFilePartitionKeyModify::Insert {
            key: "part",
            value: Some("a"),
        }],
    );
    loser.add_files(Box::new(ArrowEngineData::new(batch)));
    loser.set_reads(Reads::new(ReadScope::Nothing)).unwrap();
    let winner_version = delete_partition_a(&snapshot, &engine)
        .commit(&engine)
        .unwrap()
        .unwrap_committed()
        .commit_version();
    assert_eq!(winner_version, 2);

    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    let detection = detect(&conflicted, &winners).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 2,
        operation: Some("DELETE".into()),
        kind: ConflictKind::Occ(OccCheck::DeleteDelete),
    });
    assert_eq!(detection, expected);
}

/// T updates the deletion vector of every file of `table-with-dv-small`, and reads every file. A
/// winner removes every file first, so the winner's removes are read-delete conflicts for T.
#[test]
fn dv_update_of_file_removed_by_winner_conflicts_as_read_delete() {
    let (url, _tmp) = copy_test_table("table-with-dv-small");
    let engine = test_engine();
    let snapshot = Snapshot::builder_for(url.as_str()).build(&engine).unwrap();
    let read_version = snapshot.version();
    let paths = scan_paths(&snapshot, None);
    let dv_path = paths[0].clone();

    let scan_files: Vec<FilteredEngineData> = snapshot
        .clone()
        .scan_builder()
        .build()
        .unwrap()
        .scan_metadata(&engine)
        .unwrap()
        .map(|metadata| metadata.unwrap().scan_files)
        .collect();
    let descriptor = DeletionVectorDescriptor {
        storage_type: DeletionVectorStorageType::PersistedRelative,
        path_or_inline_dv: "dv-new.bin".into(),
        offset: Some(0),
        size_in_bytes: 1,
        cardinality: 1,
    };
    let mut loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    loser
        .update_deletion_vectors(
            HashMap::from([(dv_path, descriptor)]),
            scan_files.into_iter().map(Ok),
        )
        .unwrap();
    let read_scan = snapshot.clone().scan_builder().build().unwrap();
    let read_files = ReadFiles::from_scan(&read_scan, paths.clone()).unwrap();
    loser
        .set_reads(Reads::new(ReadScope::Files(read_files)))
        .unwrap();

    // The winner removes every file, including the one whose DV T updates.
    let mut winner = snapshot
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    for metadata in snapshot
        .clone()
        .scan_builder()
        .build()
        .unwrap()
        .scan_metadata(&engine)
        .unwrap()
    {
        winner.remove_files(metadata.unwrap().scan_files);
    }
    let winner_version = winner
        .commit(&engine)
        .unwrap()
        .unwrap_committed()
        .commit_version();
    assert_eq!(winner_version, read_version + 1);

    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    let detection = detect(&conflicted, &winners).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: winner_version,
        operation: Some("DELETE".into()),
        kind: ConflictKind::Occ(OccCheck::ReadDelete),
    });
    assert_eq!(detection, expected);
}

/// Stages the removal of the files in partition `value`, and declares them as the files read.
fn remove_partition(snapshot: &SnapshotRef, engine: &TestEngine, value: &str) -> Transaction {
    let predicate: PredicateRef = Arc::new(Expression::column(["part"]).eq(lit(value)));
    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(Some(predicate.clone()))
        .build()
        .unwrap();
    for metadata in scan.scan_metadata(engine).unwrap() {
        txn.remove_files(metadata.unwrap().scan_files);
    }
    let files = ReadFiles::from_scan(&scan, scan_paths(snapshot, Some(predicate))).unwrap();
    txn.set_reads(Reads::new(ReadScope::Files(files))).unwrap();
    txn.ack_row_tracking_preservation();
    txn
}

/// Stages one add of `path` in partition `part=value`.
fn add_file(txn: &mut Transaction, path: &str, value: &str) {
    let add_files =
        create_add_files_metadata(txn.add_files_schema(), vec![(path, 1, 0, Some(1))]).unwrap();
    let batch = modify_add_file_partition_keys(
        into_record_batch(add_files),
        &[AddFilePartitionKeyModify::Insert {
            key: "part",
            value: Some(value),
        }],
    );
    txn.add_files(Box::new(ArrowEngineData::new(batch)));
}

/// With no reads declared, T reads the whole table, so a winner's remove of any file conflicts.
#[test]
fn undeclared_reads_conflict_with_a_winner_remove_of_any_file() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    let mut loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    add_file(&mut loser, "part=a/loser.parquet", "a");
    // The winner removes a file of partition `b`, which T did not declare.
    let winner = remove_partition(&snapshot, &engine, "b");
    assert_eq!(
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        2
    );

    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    let detection = detect(&conflicted, &winners).unwrap();
    assert_eq!(
        detection,
        ConflictDetection::Conflict(Conflict {
            version: 2,
            operation: Some("DELETE".into()),
            kind: ConflictKind::Occ(OccCheck::ReadDelete),
        })
    );
}

/// T writes an app ID that a winner also writes, so the winner's `txn` conflicts with T.
#[test]
fn app_id_written_by_a_winner_conflicts_with_the_same_app_id_in_t() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    let loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap()
        .with_transaction_id("app".to_string(), 1);
    let winner = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap()
        .with_transaction_id("app".to_string(), 1);
    assert_eq!(
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        2
    );

    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    let detection = detect(&conflicted, &winners).unwrap();
    assert_eq!(
        detection,
        ConflictDetection::Conflict(Conflict {
            version: 2,
            operation: Some("WRITE".into()),
            kind: ConflictKind::Winner(WinnerRule::TxnConflict),
        })
    );
}

/// The winners must start at the conflict version. Winners of another conflict fail detection.
#[test]
fn winners_of_another_conflict_fail_detection() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let loser = snapshot_at(&url, 1)
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    commit_adds(&url, "part", &[("part=b/winner-1.parquet", "b")]);
    // This transaction reads version 2, and its attempt of version 3 conflicts with a winner.
    let other = snapshot_at(&url, 2)
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    commit_adds(&url, "part", &[("part=b/winner-2.parquet", "b")]);
    let other = other.commit(&engine).unwrap().unwrap_conflicted();
    let other_winners = other.get_winning_commits(&engine).unwrap();
    assert_eq!(other_winners.start_version(), 3);
    let conflicted = loser.commit(&engine).unwrap().unwrap_conflicted();
    assert_eq!(conflicted.conflict_version(), 2);

    let result = detect(&conflicted, &other_winners);
    assert_result_error_with_message(
        result,
        "The winning commits don't start at the conflict version 2",
    );
}

/// Winners of another table fail detection, even at the same conflict version.
#[test]
fn winners_of_another_table_fail_detection() {
    let (url, _dir) = kernel_table();
    let (other_url, _other_dir) = kernel_table();
    let engine = test_engine();
    commit_adds(&url, "part", &[("part=b/winner.parquet", "b")]);
    let conflicted =
        commit_expecting_conflict(delete_partition_a(&snapshot_at(&url, 1), &engine), &engine);

    commit_adds(&other_url, "part", &[("part=b/winner.parquet", "b")]);
    let other = commit_expecting_conflict(
        delete_partition_a(&snapshot_at(&other_url, 1), &engine),
        &engine,
    );
    let other_winners = other.get_winning_commits(&engine).unwrap();
    assert_eq!(other_winners.start_version(), conflicted.conflict_version());

    let result = detect(&conflicted, &other_winners);
    assert_result_error_with_message(result, "The winning commits are not of this table");
}

/// Under WriteSerializable, an operation that changes data keeps the append check, even without a
/// data change. Other operations that change no data drop to SnapshotIsolation under either level.
#[rstest]
#[case::optimize_under_write_serializable(
    "WriteSerializable",
    UpdateTableOperation::Optimize,
    false,
    None
)]
#[case::optimize_under_serializable("Serializable", UpdateTableOperation::Optimize, false, None)]
#[case::write_without_data_change_under_write_serializable(
    "WriteSerializable",
    UpdateTableOperation::Write,
    false,
    conflict(3, Some("WRITE"), Occ(OccCheck::ReadAppend))
)]
#[case::write_without_data_change_under_serializable(
    "Serializable",
    UpdateTableOperation::Write,
    false,
    None
)]
#[case::write_with_data_change_under_serializable(
    "Serializable",
    UpdateTableOperation::Write,
    true,
    conflict(3, Some("WRITE"), Occ(OccCheck::ReadAppend))
)]
fn isolation_level_decides_whether_a_winner_append_conflicts(
    #[case] isolation_level: &str,
    #[case] operation: UpdateTableOperation,
    #[case] data_change: bool,
    #[case] expected: Option<Conflict>,
) {
    let (url, _dir) = kernel_table();
    set_isolation_level(&url, isolation_level);
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 2);
    let mut loser = snapshot
        .clone()
        .update_table(operation, "Test/1.0", data_change)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    stage_partition_a(&mut loser, &snapshot, &engine);
    add_file(&mut loser, "part=a/rewritten.parquet", "a");
    loser.ack_row_tracking_preservation();
    commit_adds(&url, "part", &[("part=a/winner.parquet", "a")]);
    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();

    let detection = detect(&conflicted, &winners).unwrap();
    assert_eq!(
        detection,
        expected.map_or(
            ConflictDetection::NoConflict(NoConflict { version: 3 }),
            ConflictDetection::Conflict
        )
    );
}

/// Under WriteSerializable, a winner INSERT that declares `Nothing` is a blind append, so it
/// doesn't conflict with a DELETE. A winner that declares the whole table conflicts with it.
#[rstest]
#[case::winner_declares_nothing(ReadScope::Nothing, None)]
#[case::winner_declares_whole_table(
    ReadScope::WholeTable,
    conflict(3, Some("WRITE"), Occ(OccCheck::ReadAppend))
)]
fn delete_against_winner_insert_depends_on_the_winner_reads(
    #[case] winner_scope: ReadScope,
    #[case] expected: Option<Conflict>,
) {
    let (url, _dir) = kernel_table();
    set_isolation_level(&url, "WriteSerializable");
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 2);
    let loser = delete_partition_a(&snapshot, &engine);
    let mut winner = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    winner.set_reads(Reads::new(winner_scope)).unwrap();
    add_file(&mut winner, "part=a/winner.parquet", "a");
    assert_eq!(
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        3
    );

    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    let detection = detect(&conflicted, &winners).unwrap();
    assert_eq!(
        detection,
        expected.map_or(
            ConflictDetection::NoConflict(NoConflict { version: 3 }),
            ConflictDetection::Conflict
        )
    );
}

/// Both transactions remove the files of partition `a`. The winner's remove is a read-delete for T.
#[test]
fn read_delete_race_conflicts_with_the_winner_remove() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    let loser = delete_partition_a(&snapshot, &engine);
    let winner = delete_partition_a(&snapshot, &engine);
    assert_eq!(
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        2
    );

    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    let detection = detect(&conflicted, &winners).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 2,
        operation: Some("DELETE".into()),
        kind: ConflictKind::Occ(OccCheck::ReadDelete),
    });
    assert_eq!(detection, expected);
}

/// Two blind appends race. T doesn't conflict, so it rebases, appends again and commits.
#[test]
fn blind_append_race_rebases_and_commits() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    let loser = blind_append(&snapshot, &engine, "part=b/loser.parquet", "b");
    let winner = blind_append(&snapshot, &engine, "part=a/winner.parquet", "a");
    assert_eq!(
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        2
    );

    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    let detection = detect(&conflicted, &winners).unwrap();
    assert_eq!(outcome(detection), None);

    let mut rebased = conflicted.get_rebaseable(&engine, &winners).unwrap();
    assert_eq!(rebased.read_snapshot().unwrap().version(), 2);
    add_file(&mut rebased, "part=b/loser-rebased.parquet", "b");
    let committed = rebased.commit(&engine).unwrap().unwrap_committed();
    assert_eq!(committed.commit_version(), 3);
}

/// After a rebase, the engine declares its reads again. A second winner that appends to a read
/// partition then conflicts with the rebased transaction.
#[test]
fn second_winner_conflicts_with_the_reads_declared_after_the_rebase() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let loser = delete_partition_a(&snapshot_at(&url, 1), &engine);
    commit_adds(&url, "part", &[("part=b/winner-1.parquet", "b")]);
    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    assert_eq!(outcome(detect(&conflicted, &winners).unwrap()), None);

    let mut rebased = conflicted.get_rebaseable(&engine, &winners).unwrap();
    let latest = rebased.read_snapshot().unwrap().clone();
    stage_partition_a(&mut rebased, &latest, &engine);
    rebased.ack_row_tracking_preservation();
    commit_adds(&url, "part", &[("part=a/winner-2.parquet", "a")]);
    let conflicted = commit_expecting_conflict(rebased, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();

    let detection = detect(&conflicted, &winners).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 3,
        operation: Some("WRITE".into()),
        kind: ConflictKind::Occ(OccCheck::ReadAppend),
    });
    assert_eq!(detection, expected);
}

/// The rebased commit takes row IDs above the winner's high-water mark, and an in-commit timestamp
/// after the winner's.
#[test]
fn rebased_commit_takes_row_ids_and_timestamp_after_the_winner() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let mut loser = snapshot_at(&url, 1)
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    add_file(&mut loser, "part=a/loser.parquet", "a");
    loser.set_reads(Reads::new(ReadScope::Nothing)).unwrap();
    commit_adds(&url, "part", &[("part=b/winner.parquet", "b")]);
    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    assert_eq!(outcome(detect(&conflicted, &winners).unwrap()), None);

    let mut rebased = conflicted.get_rebaseable(&engine, &winners).unwrap();
    rebased.set_reads(Reads::new(ReadScope::Nothing)).unwrap();
    add_file(&mut rebased, "part=a/loser-rebased.parquet", "a");
    assert_eq!(
        rebased
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        3
    );

    let winner_high_water_mark = row_id_high_water_mark(&url, 2);
    let base_row_id = base_row_id(&url, 3, "part=a/loser-rebased.parquet");
    assert!(
        base_row_id > winner_high_water_mark,
        "base row ID {base_row_id} must follow the winner's high-water mark {winner_high_water_mark}"
    );
    assert!(in_commit_timestamp(&url, 3) > in_commit_timestamp(&url, 2));
}

/// A table partitioned by the TIMESTAMP column `ts`, with one file at `2026-10-01 08:00:00` and one
/// at `2026-10-02 08:00:00`. Partition values of this form are local times in the connector's
/// time zone.
fn timestamp_partitioned_table() -> (Url, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap();
    let engine = test_engine();
    create_table(
        url.as_str(),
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
    let files = [
        ("file-a.parquet", "2026-10-01 08:00:00"),
        ("file-b.parquet", "2026-10-02 08:00:00"),
    ];
    assert_eq!(commit_adds(&url, "ts", &files), 1);
    (url, dir)
}

#[rstest]
#[case::winner_add_in_the_read_partition_conflicts(
    "2026-10-01 08:00:00",
    Some(OccCheck::ReadAppend)
)]
#[case::winner_add_in_another_partition_passes("2026-10-02 08:00:00", None)]
fn timestamp_partition_is_read_in_the_connector_timezone(
    #[case] winner_value: &str,
    #[case] expected_check: Option<OccCheck>,
) {
    let (url, _dir) = timestamp_partitioned_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    // 2026-10-01 08:00 in America/Los_Angeles (PDT, UTC-7), in microseconds since the epoch.
    let read_micros = chrono::DateTime::parse_from_rfc3339("2026-10-01T08:00:00-07:00")
        .unwrap()
        .timestamp_micros();
    let predicate: PredicateRef = equals("ts", Scalar::Timestamp(read_micros));
    let options =
        PartitionValuesOptions::string_map_only().with_timestamp_timezone("America/Los_Angeles");
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(Some(predicate))
        .with_partition_values(options)
        .build()
        .unwrap();
    let files = ReadFiles::from_scan(&scan, vec![]).unwrap();
    let mut loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    loser
        .set_reads(Reads::new(ReadScope::Files(files)))
        .unwrap();
    let add_files = create_add_files_metadata(
        loser.add_files_schema(),
        vec![("loser.parquet", 1, 0, Some(1))],
    )
    .unwrap();
    let batch = modify_add_file_partition_keys(
        into_record_batch(add_files),
        &[AddFilePartitionKeyModify::Insert {
            key: "ts",
            value: Some("2026-10-02 08:00:00"),
        }],
    );
    loser.add_files(Box::new(ArrowEngineData::new(batch)));
    commit_adds(&url, "ts", &[("winner.parquet", winner_value)]);

    let conflicted = commit_expecting_conflict(loser, &engine);
    let winners = conflicted.get_winning_commits(&engine).unwrap();
    let expected = expected_check.map(|check| Conflict {
        version: 2,
        operation: Some("WRITE".into()),
        kind: Occ(check),
    });
    assert_eq!(outcome(detect(&conflicted, &winners).unwrap()), expected);
}
