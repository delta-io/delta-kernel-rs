//! Conflict detection with winners from real tables.

use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use rstest::rstest;

use super::end_to_end::{
    commit_expecting_conflict, delete_partition_a, detect_winners, stage_removals,
};
use super::*;
use crate::occ::ConflictKind::File;

/// Removes every file of `snapshot` in a transaction with `operation`. Returns the transaction, and
/// the inputs of T that declare every file as a file it read.
fn remove_all_files(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    operation: UpdateTableOperation,
) -> (Transaction, TxnInputs) {
    let data_change = operation != UpdateTableOperation::Optimize;
    let mut txn = snapshot
        .clone()
        .update_table(operation.clone(), "Test/1.0", data_change)
        .build(engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    let inputs = stage_removals(&mut txn, snapshot, engine, None, operation, data_change);
    (txn, inputs)
}

// === Kernel-written winners ===

#[test]
fn kernel_winners_pass_detection_and_keep_their_operations() {
    // Both winners append to partition `b`, so T, which removes partition `a`, passes.
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let (loser, inputs) = delete_partition_a(&snapshot_at(&url, 1), &engine);
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner-1.parquet", "b")]),
        2
    );
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner-2.parquet", "b")]),
        3
    );
    // WHEN T commits, and the conflict view lists the two kernel winners
    let view = commit_expecting_conflict(loser, &engine);
    // THEN the view starts at the first winner, and detection finds no conflict
    assert_eq!(
        view.winners().unwrap().start_version(),
        view.conflict_version()
    );
    assert_eq!(
        detect_winners(&engine, &view, &inputs).unwrap(),
        ConflictDetection::NoConflict(NoConflict { version: 3 })
    );
    // THEN the facts list both winners, and each keeps its WRITE operation
    let facts = view.winner_facts(&engine).unwrap();
    assert_eq!(Vec::from_iter(facts.iter().map(|f| f.version)), [2, 3]);
    for fact in &facts {
        // `commit_adds` doesn't call `with_blind_append`.
        assert_eq!(fact.operation.as_deref(), Some("WRITE"));
        assert!(!fact.is_blind_append);
    }
}

#[rstest]
#[case::predicate_on_physical_name_matches(
    "x",
    conflict(1, Some("WRITE"), File(FileCheck::ReadAppend))
)]
#[case::other_partition_value_passes("y", None)]
fn kernel_append_matches_physical_partition_column(
    #[case] predicate_value: &str,
    #[case] expected: Option<Conflict>,
) {
    // `partition_cm/name` uses name-mode column mapping, so the partition column has a physical
    // name. The winner adds a file under that name, and T's predicate must use it too.
    let (url, _dir) = copy_table("partition_cm/name").unwrap();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 0);
    let physical = snapshot
        .schema()
        .field("category")
        .unwrap()
        .physical_name(ColumnMappingMode::Name)
        .to_string();
    // The predicate names the physical column, so the read files take it as given.
    let predicate: PredicateRef =
        Arc::new(Expression::column([physical.as_str()]).eq(lit(predicate_value)));
    let partition_schema = Arc::new(
        StructType::try_new([StructField::nullable(physical.clone(), DataType::STRING)]).unwrap(),
    );
    let files = ReadFiles::new(vec![], partition_schema, 0, url.clone())
        .with_partition_predicate(predicate);
    let inputs = TxnInputs::new(&snapshot, UpdateTableOperation::Delete)
        .unwrap()
        .with_reads(Reads::new(ReadScope::Files(files)));
    let loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    commit_adds(&url, &physical, &[("added.parquet", "x")]);
    let view = commit_expecting_conflict(loser, &engine);
    assert_eq!(
        outcome(detect_winners(&engine, &view, &inputs).unwrap()),
        expected
    );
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
    conflict(1, Some("DELETE"), File(FileCheck::ReadDelete))
)]
#[case::dv_update_with_commit_info_appends_for_delete(
    "table-with-dv-small",
    0,
    UpdateTableOperation::Delete,
    conflict(1, Some("DELETE"), File(FileCheck::ReadAppend))
)]
// Version 3 is an OPTIMIZE with `dataChange=false`. It removes both files that T read at version 2.
// Delta Spark's read-delete check does not depend on `dataChange`, and an OPTIMIZE loser skips the
// add check.
#[case::optimize_removes_read_files_under_snapshot_isolation(
    "cdf-table-with-cdc-and-dvs",
    2,
    UpdateTableOperation::Optimize,
    conflict(3, Some("OPTIMIZE"), File(FileCheck::ReadDelete))
)]
fn fixture_loser_that_read_every_file(
    #[case] table: &str,
    #[case] read_version: Version,
    #[case] operation: UpdateTableOperation,
    #[case] expected: Option<Conflict>,
) {
    let (url, _tmp) = copy_table(table).unwrap();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, read_version);
    let (loser, inputs) = remove_all_files(&snapshot, &engine, operation);
    let view = commit_expecting_conflict(loser, &engine);
    assert_eq!(
        outcome(detect_winners(&engine, &view, &inputs).unwrap()),
        expected
    );
}

#[test]
fn cdc_only_winners_pass_and_keep_their_operations() {
    // Each winner has only `commitInfo` and `cdc` actions. Delta Spark does not count `cdc` as an
    // add or a remove.
    let (url, _tmp) = copy_table("cdf-table-update-ops").unwrap();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 0);
    let (loser, inputs) = remove_all_files(&snapshot, &engine, UpdateTableOperation::Delete);
    // WHEN T commits after the two CDC-only winners
    let view = commit_expecting_conflict(loser, &engine);
    // THEN detection finds no conflict, and the winners keep their operations and are not blind
    // appends
    assert_eq!(
        outcome(detect_winners(&engine, &view, &inputs).unwrap()),
        None
    );
    let facts = view.winner_facts(&engine).unwrap();
    let operations = Vec::from_iter(facts.iter().map(|f| f.operation.as_deref()));
    assert_eq!(operations, [Some("Manual Update"), Some("Manual Update")]);
    assert!(facts.iter().all(|f| !f.is_blind_append));
}
