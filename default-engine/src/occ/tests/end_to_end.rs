use delta_kernel::scan::PartitionValuesOptions;
use delta_kernel::transaction::Transaction;
use rstest::rstest;

use super::*;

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
