//! Commit races between a losing transaction T and its winners, on real tables in temporary
//! directories.
//!
//! Each test stages T, commits the winners, and commits T. The commit returns the conflict view,
//! and `detect_conflicts` checks the inputs of T against it. Most tests have T delete partition
//! `a` and declare the files it read, with the winner writing first. Some have T update a deletion
//! vector instead. The helpers at the top build the tables and stage T. Tests that need another
//! shape of T stage it inline.

use std::collections::HashMap;

use delta_kernel::Version;
use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::expressions::{Predicate, col};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::scan::PartitionValuesOptions;
use delta_kernel::schema::{DataType, SchemaRef, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::transaction::Transaction;
use rstest::rstest;
use test_utils::{
    AddFilePartitionKeyModify, add_commit, create_add_files_metadata, into_record_batch,
    modify_add_file_partition_keys,
};

use super::*;
use crate::occ::ConflictKind::File;

fn partition_a() -> PredicateRef {
    equals("part", "a")
}

fn equals(column: &str, value: impl Into<Scalar>) -> PredicateRef {
    Arc::new(Expression::column([column]).eq(lit(value)))
}

/// Starts a DELETE of partition `a` on `snapshot`. Returns the transaction, and the inputs of T
/// that declare the files it removes as the files it read.
pub(super) fn delete_partition_a(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
) -> (Transaction, TxnInputs) {
    let (mut txn, inputs) = removal_attempt(
        snapshot,
        engine,
        Some(partition_a()),
        UpdateTableOperation::Delete,
        true,
    );
    // Deleting whole files preserves the row IDs of the remaining rows.
    txn.ack_row_tracking_preservation();
    (txn, inputs)
}

/// Builds a transaction and its inputs for the files selected by `predicate`.
pub(super) fn removal_attempt(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    predicate: Option<PredicateRef>,
    operation: UpdateTableOperation,
    data_change: bool,
) -> (Transaction, TxnInputs) {
    let mut txn = snapshot
        .clone()
        .update_table(operation.clone(), "Test/1.0", data_change)
        .build(engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let inputs = stage_removals(
        &mut txn,
        snapshot,
        engine,
        predicate,
        operation,
        data_change,
    );
    (txn, inputs)
}

/// Removes the files of `snapshot` that `predicate` selects, or every file with no predicate, from
/// `txn`. Returns the inputs of T for `operation`, which declare the same files as the files it
/// read and removed.
pub(super) fn stage_removals(
    txn: &mut Transaction,
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    predicate: Option<PredicateRef>,
    operation: UpdateTableOperation,
    data_change: bool,
) -> TxnInputs {
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(predicate)
        .build()
        .unwrap();
    let mut files = ReadFiles::from_scan(&scan).unwrap();
    let mut inputs = TxnInputs::new(snapshot, operation)
        .unwrap()
        .with_changed_metadata(false)
        .with_protocol_change(false)
        .with_data_change(data_change);
    for metadata in scan.scan_metadata(engine).unwrap() {
        let metadata = metadata.unwrap();
        files = files.with_scan_metadata(&metadata).unwrap();
        inputs = inputs.with_removed_files(&metadata.scan_files).unwrap();
        txn.remove_files(metadata.scan_files);
    }
    inputs.with_reads(Reads::new(ReadScope::Files(files)))
}

/// Stages one add of `path` in the partition `key=value` on `txn`. Returns `inputs` with the add.
pub(super) fn stage_add(
    txn: &mut Transaction,
    inputs: TxnInputs,
    key: &str,
    path: &str,
    value: &str,
) -> TxnInputs {
    let batch = partitioned_add_batch(txn.add_files_schema(), key, path, value);
    let inputs = inputs.with_added_files(&batch).unwrap();
    txn.add_files(Box::new(batch));
    inputs
}

pub(super) fn commit_expecting_conflict(txn: Transaction, engine: &dyn Engine) -> ConflictView {
    txn.commit(engine).unwrap().unwrap_conflicted()
}

/// Runs conflict detection for T with `inputs` against the winners of `view`.
pub(super) fn detect_winners(
    engine: &dyn Engine,
    view: &ConflictView,
    inputs: &TxnInputs,
) -> KernelResult<ConflictDetection> {
    detect_conflicts(&SyncPlanExecutor::default(), engine, view, inputs)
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
    column_mapped_table("name")
}

/// A table partitioned by `part` with column mapping `mode`, with one file in partition `a` and
/// one in partition `b` at version 1.
fn column_mapped_table(mode: &str) -> (Url, TempDir) {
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
    .with_table_properties([("delta.columnMapping.mode", mode)])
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

/// The partition schema of a name-mode table, keyed by the physical name of `part`.
fn physical_part_schema(url: &Url) -> SchemaRef {
    let physical = physical_name_of(url, 1, "part");
    Arc::new(StructType::try_new([StructField::nullable(physical, DataType::STRING)]).unwrap())
}

#[rstest]
fn scan_scope_conflicts_with_append_to_read_partition_under_each_column_mapping(
    #[values("none", "name", "id")] mode: &str,
) {
    let (url, _dir) = column_mapped_table(mode);
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(Some(partition_a()))
        .build()
        .unwrap();
    let files = read_files_of(&scan, &engine).unwrap();
    // The scan predicate names the partition column by its physical name.
    let physical = physical_name_of(&url, 1, "part");
    assert_eq!(
        files.partition_predicate().map(|p| p.as_ref().clone()),
        Some(equals(&physical, "a").as_ref().clone()),
    );

    let (loser, inputs) = delete_partition_a(&snapshot, &engine);
    assert_eq!(commit_adds(&url, &physical, &[("added.parquet", "a")]), 2);
    let view = commit_expecting_conflict(loser, &engine);

    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 2,
        operation: Some("WRITE".into()),
        kind: File(FileCheck::ReadAppend),
    });
    assert_eq!(detection, expected);
}

#[test]
fn read_files_with_a_partition_schema_that_differs_from_the_table_fail_detection() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    let (loser, _) = delete_partition_a(&snapshot, &engine);
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner.parquet", "b")]),
        2
    );
    let view = commit_expecting_conflict(loser, &engine);
    let other = schema_ref! { nullable "other": STRING };
    let files = ReadFiles::new(vec![], other, 1, url.clone());
    let inputs = TxnInputs::new(&snapshot, UpdateTableOperation::Delete)
        .unwrap()
        .with_reads(Reads::new(ReadScope::Files(files)));
    let result = detect_winners(&engine, &view, &inputs);
    assert_error(result, ExpectedError::InvalidState);
}

#[test]
fn partition_predicate_on_the_logical_name_of_a_name_mode_table_is_rejected() {
    // GIVEN a name-mode table, and a T that deletes partition `a`
    let (url, _dir) = name_mode_table();
    let engine = test_engine();
    let physical_schema = physical_part_schema(&url);
    let (loser, _) = delete_partition_a(&snapshot_at(&url, 1), &engine);
    // The winner appends to partition `b`, which T didn't read.
    let physical = physical_name_of(&url, 1, "part");
    assert_eq!(commit_adds(&url, &physical, &[("added.parquet", "b")]), 2);
    let view = commit_expecting_conflict(loser, &engine);
    // WHEN T declares its reads with a predicate on the logical name `part`, which the table
    // stores as its physical name
    let read_paths = scan_paths(&snapshot_at(&url, 1), Some(partition_a()));
    let read_files = ReadFiles::new(read_paths, physical_schema, 1, url.clone())
        .with_partition_predicate(partition_a());
    let inputs = TxnInputs::new(&snapshot_at(&url, 1), UpdateTableOperation::Delete)
        .unwrap()
        .with_reads(Reads::new(ReadScope::Files(read_files)));
    // THEN detection fails, because `part` is not a partition column of the table
    let result = detect_winners(&engine, &view, &inputs);
    assert_error(result, ExpectedError::InvalidState);
}

#[test]
fn scan_scope_on_name_mode_table_ignores_append_to_another_partition() {
    let (url, _dir) = name_mode_table();
    let engine = test_engine();
    let (loser, inputs) = delete_partition_a(&snapshot_at(&url, 1), &engine);
    let physical = physical_part_schema(&url);
    let physical_name = physical.field_names().next().unwrap().to_string();
    assert_eq!(
        commit_adds(&url, &physical_name, &[("added.parquet", "b")]),
        2
    );
    let view = commit_expecting_conflict(loser, &engine);

    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    let ConflictDetection::NoConflict(no_conflict) = detection else {
        panic!("expected no conflict, got {detection:?}");
    };
    assert_eq!(no_conflict.version, 2);
}

#[test]
fn rebased_transaction_that_declares_the_reads_of_its_first_scan_fails_detection() {
    // GIVEN a T that deletes partition `a` and reads the scan of version 1, and a winner that
    // appends to partition `b`, so T rebases without a conflict
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let first_snapshot = snapshot_at(&url, 1);
    let (loser, inputs) = delete_partition_a(&first_snapshot, &engine);
    let first_scan = first_snapshot
        .clone()
        .scan_builder()
        .with_predicate(Some(partition_a()))
        .build()
        .unwrap();
    let first_reads = read_files_of(&first_scan, &engine).unwrap();
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner.parquet", "b")]),
        2
    );
    let view = commit_expecting_conflict(loser, &engine);
    assert!(matches!(
        detect_winners(&engine, &view, &inputs).unwrap(),
        ConflictDetection::NoConflict(_)
    ));

    let (latest, committer) = view.into_next_attempt(&engine).unwrap();
    assert_eq!(latest.version(), 2);
    let mut second = latest
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(&engine, committer)
        .unwrap();
    // WHEN the second attempt declares the reads of the scan of version 1, which is not its read
    // snapshot, and a second winner appends to partition `b` after that
    let stale_inputs = TxnInputs::new(&latest, UpdateTableOperation::Delete)
        .unwrap()
        .with_reads(Reads::new(ReadScope::Files(first_reads)));
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/second.parquet", "b")]),
        3
    );
    second.ack_row_tracking_preservation();
    let view = second.commit(&engine).unwrap().unwrap_conflicted();
    // THEN detection rejects the stale reads.
    let result = detect_winners(&engine, &view, &stale_inputs);
    assert_error(result, ExpectedError::InvalidState);
}

#[test]
fn non_conflicting_winner_is_rebased_and_loser_commits() {
    // GIVEN a T that deletes partition `a`, and a winner that appends to partition `b`
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let (loser, inputs) = delete_partition_a(&snapshot_at(&url, 1), &engine);
    // The winner appends to partition `b`, which the loser didn't read.
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner.parquet", "b")]),
        2
    );
    let view = commit_expecting_conflict(loser, &engine);

    // THEN detection finds no conflict, so T rebases onto version 2
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    let ConflictDetection::NoConflict(no_conflict) = detection else {
        panic!("expected no conflict, got {detection:?}");
    };
    assert_eq!(no_conflict.version, 2);

    // WHEN T stages its removals again on version 2 and commits
    let (latest, committer) = view.into_next_attempt(&engine).unwrap();
    assert_eq!(latest.version(), 2);
    let mut rebased = latest
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(&engine, committer)
        .unwrap();
    let _ = stage_removals(
        &mut rebased,
        &latest,
        &engine,
        Some(partition_a()),
        UpdateTableOperation::Delete,
        true,
    );
    rebased.ack_row_tracking_preservation();
    let committed = rebased.commit(&engine).unwrap().unwrap_committed();
    assert_eq!(committed.commit_version(), 3);

    // THEN the table keeps the winner's file and drops the files of partition `a`
    let remaining = scan_paths(&snapshot_at(&url, 3), None);
    assert!(remaining.iter().all(|path| !path.starts_with("part=a/")));
    assert!(remaining.iter().any(|path| path == "part=b/winner.parquet"));
}

#[test]
fn winner_that_appends_to_read_partition_conflicts() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let (loser, inputs) = delete_partition_a(&snapshot_at(&url, 1), &engine);
    // The winner appends to partition `a`, which the loser read.
    assert_eq!(
        commit_adds(&url, "part", &[("part=a/winner.parquet", "a")]),
        2
    );
    let view = commit_expecting_conflict(loser, &engine);

    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 2,
        operation: Some("WRITE".into()),
        kind: ConflictKind::File(FileCheck::ReadAppend),
    });
    assert_eq!(detection, expected);
}

/// A table partitioned by `date` and `region`, with one winner that adds a file in the partition
/// `(winner_date, winner_region)` at version 1. T deletes the partition `(DELETED_DATE, "us")`.
#[rstest]
#[case::both_values_match(
    DELETED_DATE,
    "us",
    conflict(1, Some("WRITE"), ConflictKind::File(FileCheck::ReadAppend))
)]
#[case::other_region_passes(DELETED_DATE, "eu", None)]
#[case::other_date_passes(OTHER_DATE, "us", None)]
fn two_partition_columns_must_both_match(
    #[case] winner_date: &str,
    #[case] winner_region: &str,
    #[case] expected: Option<Conflict>,
) {
    // GIVEN a table partitioned by `date` and `region`, and a T that deletes `(DELETED_DATE, us)`
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap();
    let engine = test_engine();
    create_table(
        url.as_str(),
        schema_ref! { nullable "id": INTEGER, nullable "date": DATE, nullable "region": STRING },
        "Test/1.0",
        true,
    )
    .with_data_layout(DataLayout::partitioned(["date", "region"]))
    .build(&engine, Box::new(FileSystemCommitter::new()))
    .unwrap()
    .commit(&engine)
    .unwrap()
    .unwrap_committed();
    let snapshot = snapshot_at(&url, 0);
    let predicate: PredicateRef = Arc::new(Predicate::and(
        col!("date").eq(lit(date(DELETED_DATE))),
        col!("region").eq(lit("us")),
    ));
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(Some(predicate))
        .build()
        .unwrap();
    let files = ReadFiles::from_scan(&scan).unwrap();
    let inputs = TxnInputs::new(&snapshot, UpdateTableOperation::Delete)
        .unwrap()
        .with_reads(Reads::new(ReadScope::Files(files)));
    let loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();

    // WHEN a winner adds a file in partition `(winner_date, winner_region)` and commits
    let mut winner = snapshot
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let add_files = create_add_files_metadata(
        winner.add_files_schema(),
        vec![("part-winner.parquet", 1, 0, Some(1))],
    )
    .unwrap();
    let batch = modify_add_file_partition_keys(
        into_record_batch(add_files),
        &[
            AddFilePartitionKeyModify::Insert {
                key: "date",
                value: Some(winner_date),
            },
            AddFilePartitionKeyModify::Insert {
                key: "region",
                value: Some(winner_region),
            },
        ],
    );
    winner.add_files(Box::new(ArrowEngineData::new(batch)));
    winner.commit(&engine).unwrap().unwrap_committed();

    let view = commit_expecting_conflict(loser, &engine);
    // THEN T conflicts only when the winner's partition matches both columns of the read scope
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    assert_eq!(outcome(detection), expected);
}

/// A blind append of one file in partition `part=value`, staged on `snapshot`. Returns the
/// transaction and the inputs of T, which declare that T reads nothing.
fn blind_append(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    path: &str,
    value: &str,
) -> (Transaction, TxnInputs) {
    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .with_blind_append()
        .build(engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let inputs = TxnInputs::new(snapshot, UpdateTableOperation::Write)
        .unwrap()
        .with_blind_append(true)
        .with_reads(Reads::new(ReadScope::Nothing));
    let inputs = stage_add(&mut txn, inputs, "part", path, value);
    (txn, inputs)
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
    let inputs = TxnInputs::new(&snapshot, UpdateTableOperation::Write)
        .unwrap()
        .with_data_change(false)
        .with_reads(Reads::new(ReadScope::Nothing));
    let inputs = stage_add(&mut loser, inputs, "part", "part=a/file-a.parquet", "a");
    let (winner, _) = delete_partition_a(&snapshot, &engine);
    let winner_version = winner
        .commit(&engine)
        .unwrap()
        .unwrap_committed()
        .commit_version();
    assert_eq!(winner_version, 2);

    let view = commit_expecting_conflict(loser, &engine);
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 2,
        operation: Some("DELETE".into()),
        kind: ConflictKind::File(FileCheck::DeleteDelete),
    });
    assert_eq!(detection, expected);
}

/// The scan files of `snapshot` with no predicate, one entry for each batch of the scan.
fn all_scan_files(snapshot: &SnapshotRef, engine: &dyn Engine) -> Vec<FilteredEngineData> {
    snapshot
        .clone()
        .scan_builder()
        .build()
        .unwrap()
        .scan_metadata(engine)
        .unwrap()
        .map(|metadata| metadata.unwrap().scan_files)
        .collect()
}

/// T updates the deletion vector of every file of `table-with-dv-small`, and reads every file. A
/// winner removes every file first, so the winner's removes are read-delete conflicts for T.
#[test]
fn dv_update_of_file_removed_by_winner_conflicts_as_read_delete() {
    // GIVEN a T that updates the DV of every file and reads every file of the table
    let (url, _tmp) = copy_table("table-with-dv-small").unwrap();
    let engine = test_engine();
    let snapshot = Snapshot::builder_for(url.as_str()).build(&engine).unwrap();
    let read_version = snapshot.version();
    let paths = scan_paths(&snapshot, None);
    let dv_path = paths[0].clone();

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
    let inputs = TxnInputs::new(&snapshot, UpdateTableOperation::Delete)
        .unwrap()
        .with_dv_updated_files([dv_path.clone()]);
    loser
        .update_deletion_vectors(
            HashMap::from([(dv_path, descriptor)]),
            all_scan_files(&snapshot, &engine).into_iter().map(Ok),
        )
        .unwrap();
    let read_scan = snapshot.clone().scan_builder().build().unwrap();
    let read_files = read_files_of(&read_scan, &engine).unwrap();
    let inputs = inputs.with_reads(Reads::new(ReadScope::Files(read_files)));

    // WHEN a winner removes every file, including the one whose DV T updates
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

    // THEN the winner's remove is a read-delete for T
    let view = commit_expecting_conflict(loser, &engine);
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: winner_version,
        operation: Some("DELETE".into()),
        kind: ConflictKind::File(FileCheck::ReadDelete),
    });
    assert_eq!(detection, expected);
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
    let inputs = stage_add(
        &mut loser,
        TxnInputs::new(&snapshot, UpdateTableOperation::Write).unwrap(),
        "part",
        "part=a/loser.parquet",
        "a",
    );
    // The winner removes a file of partition `b`, which T did not declare.
    let (winner, _) = remove_partition(&snapshot, &engine, "b");
    assert_eq!(
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        2
    );

    let view = commit_expecting_conflict(loser, &engine);
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    assert_eq!(
        detection,
        ConflictDetection::Conflict(Conflict {
            version: 2,
            operation: Some("DELETE".into()),
            kind: ConflictKind::File(FileCheck::ReadDelete),
        })
    );
}

/// Starts a DELETE of the files of partition `value`. Returns the transaction, and the inputs of T
/// that declare those files as its reads and removes.
fn remove_partition(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    value: &str,
) -> (Transaction, TxnInputs) {
    let (mut txn, inputs) = removal_attempt(
        snapshot,
        engine,
        Some(equals("part", value)),
        UpdateTableOperation::Delete,
        true,
    );
    txn.ack_row_tracking_preservation();
    (txn, inputs)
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
    let inputs = TxnInputs::new(&snapshot, UpdateTableOperation::Write)
        .unwrap()
        .with_written_app_ids(["app"]);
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

    let view = commit_expecting_conflict(loser, &engine);
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    assert_eq!(
        detection,
        ConflictDetection::Conflict(Conflict {
            version: 2,
            operation: Some("WRITE".into()),
            kind: ConflictKind::Winner(WinnerRule::TxnConflict),
        })
    );
}

/// Writes a commit at `version` of the table at `url`, with the raw `actions`. The kernel never
/// writes such a commit, so these tests use it for malformed winner actions.
fn write_raw_commit(url: &Url, version: Version, actions: &[Value]) {
    let store = LocalFileSystem::new();
    let body = Vec::from_iter(actions.iter().map(Value::to_string)).join("\n");
    futures::executor::block_on(add_commit(url.as_str(), &store, version, body)).unwrap();
}

/// Runs a T that removes partition `a` at version 1, against a winner at version 2 with `actions`.
/// Returns the detection of T.
fn detect_malformed_winner(actions: &[Value]) -> KernelResult<ConflictDetection> {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let (loser, inputs) = delete_partition_a(&snapshot_at(&url, 1), &engine);
    write_raw_commit(&url, 2, actions);
    let view = commit_expecting_conflict(loser, &engine);
    detect_winners(&engine, &view, &inputs)
}

/// A winner with a NULL `path` in a file action fails detection in the file-row check.
#[test]
fn malformed_winner_file_fails_detection_through_the_real_reader() {
    let result = detect_malformed_winner(&[commit_info("OPTIMIZE"), remove_without_path()]);
    assert_error(result, ExpectedError::InvalidLog);
}

/// An add without `partitionValues` from the real reader has a NULL `partition`, so it matches.
#[test]
fn add_without_partition_values_conflicts_through_the_real_reader() {
    let actions = vec![
        commit_info("WRITE"),
        json!({"add": {"path": "part=a/winner.parquet", "size": 1, "modificationTime": 0,
                       "dataChange": true}}),
    ];
    let detection = detect_malformed_winner(&actions).unwrap();
    assert_eq!(
        outcome(detection),
        conflict(2, Some("WRITE"), File(FileCheck::ReadAppend))
    );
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
    conflict(3, Some("WRITE"), File(FileCheck::ReadAppend))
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
    conflict(3, Some("WRITE"), File(FileCheck::ReadAppend))
)]
fn isolation_level_decides_whether_a_winner_append_conflicts(
    #[case] isolation_level: &str,
    #[case] operation: UpdateTableOperation,
    #[case] data_change: bool,
    #[case] expected: Option<Conflict>,
) {
    // GIVEN a table with the isolation level of the case, and a T that removes partition `a` and
    // adds a file to it under the case's operation and data change flag
    let (url, _dir) = kernel_table();
    set_isolation_level(&url, isolation_level);
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 2);
    let (mut loser, inputs) = removal_attempt(
        &snapshot,
        &engine,
        Some(partition_a()),
        operation,
        data_change,
    );
    let inputs = stage_add(&mut loser, inputs, "part", "part=a/rewritten.parquet", "a");
    loser.ack_row_tracking_preservation();
    // WHEN a winner appends to partition `a`, which T read, and commits first
    commit_adds(&url, "part", &[("part=a/winner.parquet", "a")]);
    let view = commit_expecting_conflict(loser, &engine);

    // THEN the case's expected outcome holds: a conflict, or no conflict at version 3
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    assert_eq!(
        detection,
        expected.map_or(
            ConflictDetection::NoConflict(NoConflict { version: 3 }),
            ConflictDetection::Conflict
        )
    );
}

/// Under WriteSerializable, a winner INSERT that is a blind append doesn't conflict with a DELETE.
/// A winner that is not a blind append conflicts with it.
#[rstest]
#[case::winner_is_blind_append(true, None)]
#[case::winner_is_not_blind_append(false, conflict(3, Some("WRITE"), File(FileCheck::ReadAppend)))]
fn delete_against_winner_insert_depends_on_whether_the_winner_is_a_blind_append(
    #[case] winner_is_blind_append: bool,
    #[case] expected: Option<Conflict>,
) {
    let (url, _dir) = kernel_table();
    set_isolation_level(&url, "WriteSerializable");
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 2);
    let (loser, inputs) = delete_partition_a(&snapshot, &engine);
    let builder = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true);
    let builder = if winner_is_blind_append {
        builder.with_blind_append()
    } else {
        builder
    };
    let mut winner = builder
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let batch = partitioned_add_batch(
        winner.add_files_schema(),
        "part",
        "part=a/winner.parquet",
        "a",
    );
    winner.add_files(Box::new(batch));
    assert_eq!(
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        3
    );

    let view = commit_expecting_conflict(loser, &engine);
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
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
    let (loser, inputs) = delete_partition_a(&snapshot, &engine);
    let (winner, _) = delete_partition_a(&snapshot, &engine);
    assert_eq!(
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        2
    );

    let view = commit_expecting_conflict(loser, &engine);
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 2,
        operation: Some("DELETE".into()),
        kind: ConflictKind::File(FileCheck::ReadDelete),
    });
    assert_eq!(detection, expected);
}

/// Two blind appends race. T doesn't conflict, so it rebases, appends again and commits.
#[test]
fn blind_append_race_rebases_and_commits() {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    let (loser, inputs) = blind_append(&snapshot, &engine, "part=b/loser.parquet", "b");
    let (winner, _) = blind_append(&snapshot, &engine, "part=a/winner.parquet", "a");
    assert_eq!(
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        2
    );

    let view = commit_expecting_conflict(loser, &engine);
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    assert_eq!(outcome(detection), None);

    let (latest, committer) = view.into_next_attempt(&engine).unwrap();
    assert_eq!(latest.version(), 2);
    let mut rebased = latest
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .with_blind_append()
        .build(&engine, committer)
        .unwrap();
    let rebased_inputs = TxnInputs::new(&latest, UpdateTableOperation::Write)
        .unwrap()
        .with_blind_append(true)
        .with_reads(Reads::new(ReadScope::Nothing));
    let _ = stage_add(
        &mut rebased,
        rebased_inputs,
        "part",
        "part=b/loser-rebased.parquet",
        "b",
    );
    let committed = rebased.commit(&engine).unwrap().unwrap_committed();
    assert_eq!(committed.commit_version(), 3);
}

/// After a rebase, the engine declares its reads again. A second winner that appends to a read
/// partition then conflicts with the rebased transaction.
#[test]
fn second_winner_conflicts_with_the_reads_declared_after_the_rebase() {
    // GIVEN a T that removes partition `a`, and a first winner that appends to partition `b`, so
    // T rebases
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let (loser, inputs) = delete_partition_a(&snapshot_at(&url, 1), &engine);
    commit_adds(&url, "part", &[("part=b/winner-1.parquet", "b")]);
    let view = commit_expecting_conflict(loser, &engine);
    assert_eq!(
        outcome(detect_winners(&engine, &view, &inputs).unwrap()),
        None
    );

    let (latest, committer) = view.into_next_attempt(&engine).unwrap();
    let mut rebased = latest
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(&engine, committer)
        .unwrap();
    let rebased_inputs = stage_removals(
        &mut rebased,
        &latest,
        &engine,
        Some(partition_a()),
        UpdateTableOperation::Delete,
        true,
    );
    rebased.ack_row_tracking_preservation();
    // WHEN a second winner appends to partition `a`, which the rebased T reads
    commit_adds(&url, "part", &[("part=a/winner-2.parquet", "a")]);
    let view = commit_expecting_conflict(rebased, &engine);

    // THEN the second winner conflicts with the reads that the rebased T declared after the first
    let detection = detect_winners(&engine, &view, &rebased_inputs).unwrap();
    let expected = ConflictDetection::Conflict(Conflict {
        version: 3,
        operation: Some("WRITE".into()),
        kind: ConflictKind::File(FileCheck::ReadAppend),
    });
    assert_eq!(detection, expected);
}

#[rstest]
#[case::file_append_in_read_partition(Some("a"), Some(ConflictKind::File(FileCheck::ReadAppend)))]
#[case::file_append_in_other_partition(Some("b"), None)]
#[case::app_id_update(None, Some(ConflictKind::Winner(WinnerRule::TxnConflict)))]
fn second_conflict_after_rebase_checks_the_reads_declared_for_the_next_attempt(
    #[case] append_partition: Option<&str>,
    #[case] expected_kind: Option<ConflictKind>,
) {
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let first_snapshot = snapshot_at(&url, 1);
    let (loser, inputs) = delete_partition_a(&first_snapshot, &engine);
    let reads = inputs.reads().clone().with_app_ids(["read-app"]);
    let inputs = inputs.with_reads(reads);
    let checked_reads = inputs.reads().clone();
    let checked_app_ids = checked_reads.app_ids().to_vec();
    let expected_app_ids = vec!["read-app".to_string()];
    assert_eq!(checked_app_ids, expected_app_ids);
    let checked_files = match checked_reads.scope() {
        ReadScope::Files(files) => files.clone(),
        _ => panic!("expected a files read scope"),
    };
    let checked_paths = checked_files.read_files().to_vec();
    commit_adds(&url, "part", &[("part=b/winner-1.parquet", "b")]);
    let view = commit_expecting_conflict(loser, &engine);
    let first_detection = detect_winners(&engine, &view, &inputs).unwrap();
    let first_passed = matches!(first_detection, ConflictDetection::NoConflict(_));
    assert!(first_passed);

    let (latest, committer) = view.into_next_attempt(&engine).unwrap();
    let rebound_reads = checked_reads.for_next_attempt(&latest).unwrap();
    let mut rebased = latest
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(&engine, committer)
        .unwrap();
    let rebased_inputs = stage_removals(
        &mut rebased,
        &latest,
        &engine,
        Some(partition_a()),
        UpdateTableOperation::Delete,
        true,
    )
    .with_reads(rebound_reads);
    let rebound_app_ids = rebased_inputs.reads().app_ids().to_vec();
    assert_eq!(rebound_app_ids, checked_app_ids);
    let rebound_paths = match rebased_inputs.reads().scope() {
        ReadScope::Files(files) => files.read_files().to_vec(),
        _ => panic!("expected a files read scope"),
    };
    assert_eq!(rebound_paths, checked_paths);
    rebased.ack_row_tracking_preservation();

    let winner_version = if let Some(partition) = append_partition {
        let path = format!("part={partition}/winner-2.parquet");
        commit_adds(&url, "part", &[(&path, partition)])
    } else {
        let winner = latest
            .clone()
            .update_table(UpdateTableOperation::Write, "Test/1.0", true)
            .build(&engine, Box::new(FileSystemCommitter::new()))
            .unwrap()
            .with_transaction_id("read-app".to_string(), 1);
        winner
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version()
    };
    let expected_version = 3;
    assert_eq!(winner_version, expected_version);
    let view = commit_expecting_conflict(rebased, &engine);
    let actual = detect_winners(&engine, &view, &rebased_inputs).unwrap();
    let expected = match expected_kind {
        Some(kind) => ConflictDetection::Conflict(Conflict {
            version: 3,
            operation: Some("WRITE".into()),
            kind,
        }),
        None => ConflictDetection::NoConflict(NoConflict { version: 3 }),
    };
    assert_eq!(actual, expected);
}

/// The rebased commit takes row IDs above the winner's high-water mark, and an in-commit timestamp
/// after the winner's.
#[test]
fn rebased_commit_takes_row_ids_and_timestamp_after_the_winner() {
    // GIVEN a T that adds a file to partition `a`, and a winner that commits first with a file in
    // partition `b`, so T rebases
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
    let mut loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let inputs = stage_add(
        &mut loser,
        TxnInputs::new(&snapshot, UpdateTableOperation::Write)
            .unwrap()
            .with_reads(Reads::new(ReadScope::Nothing)),
        "part",
        "part=a/loser.parquet",
        "a",
    );
    commit_adds(&url, "part", &[("part=b/winner.parquet", "b")]);
    let view = commit_expecting_conflict(loser, &engine);
    assert_eq!(
        outcome(detect_winners(&engine, &view, &inputs).unwrap()),
        None
    );

    let (latest, committer) = view.into_next_attempt(&engine).unwrap();
    let mut rebased = latest
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, committer)
        .unwrap();
    let rebased_inputs = TxnInputs::new(&latest, UpdateTableOperation::Write)
        .unwrap()
        .with_reads(Reads::new(ReadScope::Nothing));
    let _ = stage_add(
        &mut rebased,
        rebased_inputs,
        "part",
        "part=a/loser-rebased.parquet",
        "a",
    );
    assert_eq!(
        rebased
            .commit(&engine)
            .unwrap()
            .unwrap_committed()
            .commit_version(),
        3
    );

    // THEN the rebased commit's row IDs and in-commit timestamp follow the winner's
    let winner_high_water_mark = row_id_high_water_mark(&url, 2);
    let base_row_id = base_row_id(&url, 3, "part=a/loser-rebased.parquet");
    assert!(
        base_row_id > winner_high_water_mark,
        "base row ID {base_row_id} must follow the winner's high-water mark \
         {winner_high_water_mark}"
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

fn timestamp_partition_detection(winner_value: &str) -> Option<Conflict> {
    let (url, _dir) = timestamp_partitioned_table();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 1);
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
    let files = ReadFiles::from_scan(&scan).unwrap();
    let mut loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let inputs = stage_add(
        &mut loser,
        TxnInputs::new(&snapshot, UpdateTableOperation::Write)
            .unwrap()
            .with_reads(Reads::new(ReadScope::Files(files))),
        "ts",
        "loser.parquet",
        "2026-10-02 08:00:00",
    );
    commit_adds(&url, "ts", &[("winner.parquet", winner_value)]);
    let view = commit_expecting_conflict(loser, &engine);
    let detection = detect_winners(&engine, &view, &inputs).unwrap();
    outcome(detection)
}

#[test]
fn timestamp_partition_in_connector_timezone_conflicts() {
    let actual = timestamp_partition_detection("2026-10-01 08:00:00");
    let expected = conflict(2, Some("WRITE"), ConflictKind::File(FileCheck::ReadAppend));
    assert_eq!(actual, expected);
}

#[rstest]
#[case::winner_add_in_another_partition_passes("2026-10-02 08:00:00", None)]
fn timestamp_partition_is_read_in_the_connector_timezone(
    #[case] winner_value: &str,
    #[case] expected_check: Option<FileCheck>,
) {
    let actual = timestamp_partition_detection(winner_value);
    let expected = expected_check.map(|check| Conflict {
        version: 2,
        operation: Some("WRITE".into()),
        kind: File(check),
    });
    assert_eq!(actual, expected);
}
