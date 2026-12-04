//! Conflict detection with winners from real tables.

use delta_kernel::table_features::ColumnMappingMode;
use rstest::rstest;

use super::*;
use crate::occ::ConflictKind::Occ;

// === Kernel-written winners ===

#[test]
fn kernel_winners_do_not_conflict_and_keep_their_operations() {
    // Both winners append to partition `b`, so T passes.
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
    let (relations, scope) = delete_selecting(
        &snapshot_at(&url, 1),
        schema_ref! { nullable "part": STRING },
        Some(equals("part", "a")),
    );
    let facts = partitioned_delete_facts(&scope);
    let winners = winners_after(&url, 1);
    assert_eq!(outcome(relations.detect(&facts, &winners).unwrap()), None);
    let summaries = winner_summaries(&facts, &winners);
    assert_eq!(Vec::from_iter(summaries.iter().map(|s| s.version)), [2, 3]);
    for summary in &summaries {
        // `commit_adds` doesn't call `with_blind_append`.
        assert_eq!(summary.operation.as_deref(), Some("WRITE"));
        assert!(!summary.is_blind_append);
    }
}

#[rstest]
#[case::predicate_on_physical_name_matches(
    "x",
    conflict(1, Some("WRITE"), Occ(OccCheck::ReadAppend))
)]
#[case::other_partition_value_passes("y", None)]
fn kernel_append_matches_physical_partition_column(
    #[case] predicate_value: &str,
    #[case] expected: Option<Conflict>,
) {
    // `partition_cm/name` uses name-mode column mapping, so the partition column has a physical
    // name. The winner adds a file under that name, and T's predicate must use it too.
    let (url, _dir) = copy_test_table("partition_cm/name");
    let snapshot = snapshot_at(&url, 0);
    let physical = snapshot
        .schema()
        .field("category")
        .unwrap()
        .physical_name(ColumnMappingMode::Name)
        .to_string();
    commit_adds(&url, &physical, &[("added.parquet", "x")]);
    let relations = TestRelations::new(&[], &[]);
    let scope = files_scope(
        vec![],
        schema_ref! { nullable (physical.as_str()): STRING },
        Some(equals(&physical, predicate_value)),
    );
    let facts = partitioned_delete_facts(&scope);
    assert_eq!(detect_in_table(&relations, &facts, &url, 0), expected);
}

// === Fixture-table winners ===

// A DV update removes a file and adds it back with the same path. The re-added file is a non-blind
// add, so a DELETE conflicts on the add. An OPTIMIZE drops to SnapshotIsolation, so only the
// removal conflicts.
#[rstest]
#[case::dv_update_with_commit_info_removes_read_file_for_optimize(
    "table-with-dv-small",
    0,
    make_optimize,
    conflict(1, Some("DELETE"), Occ(OccCheck::ReadDelete))
)]
#[case::dv_update_with_commit_info_appends_for_delete(
    "table-with-dv-small",
    0,
    |_: &mut LoserFacts| {},
    conflict(1, Some("DELETE"), Occ(OccCheck::ReadAppend))
)]
// Version 3 is an OPTIMIZE with `dataChange=false`. It removes both files that T read at version 2.
// Delta Spark's read-delete check does not depend on `dataChange`, and an OPTIMIZE loser skips the
// add check.
#[case::optimize_removes_read_files_under_snapshot_isolation(
    "cdf-table-with-cdc-and-dvs",
    2,
    make_optimize,
    conflict(3, Some("OPTIMIZE"), Occ(OccCheck::ReadDelete))
)]
fn fixture_loser_that_read_every_file(
    #[case] table: &str,
    #[case] read_version: Version,
    #[case] adjust: fn(&mut LoserFacts),
    #[case] expected: Option<Conflict>,
) {
    let (url, _tmp) = copy_test_table(table);
    let (relations, scope) =
        delete_selecting(&snapshot_at(&url, read_version), schema_ref! {}, None);
    let mut facts = partitioned_delete_facts(&scope);
    adjust(&mut facts);
    assert_eq!(
        detect_in_table(&relations, &facts, &url, read_version),
        expected
    );
}

#[test]
fn cdc_only_winners_pass_and_keep_their_operations() {
    // Each winner has only `commitInfo` and `cdc` actions. Delta Spark does not count `cdc` as an
    // add or a remove.
    let (url, _tmp) = copy_test_table("cdf-table-update-ops");
    let (relations, scope) = delete_selecting(&snapshot_at(&url, 0), schema_ref! {}, None);
    let facts = partitioned_delete_facts(&scope);
    let winners = winners_after(&url, 0);
    assert_eq!(outcome(relations.detect(&facts, &winners).unwrap()), None);
    let summaries = winner_summaries(&facts, &winners);
    let operations = Vec::from_iter(summaries.iter().map(|s| s.operation.as_deref()));
    assert_eq!(operations, [Some("Manual Update"), Some("Manual Update")]);
    assert!(summaries.iter().all(|s| !s.is_blind_append));
}
