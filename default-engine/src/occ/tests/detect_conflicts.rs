use rstest::rstest;
use test_utils::assert_result_error_with_message;

use super::*;
use crate::occ::ConflictKind::{Occ, Winner};
use crate::occ::winner_check_plan::{
    ROW_TRACKING_BACKFILL_OPERATION, ROW_TRACKING_UNBACKFILL_OPERATION,
};

/// Runs conflict detection for the default T after `adjust`, against the winners in `commits`.
fn detect_delete_with(
    read_scope: &ReadScope,
    adjust: impl FnOnce(&mut LoserFacts),
    commits: &[(Version, Vec<Value>)],
) -> KernelResult<Option<Conflict>> {
    let relations = TestRelations::new(&[DELETED_FILE], &[DELETED_FILE]);
    let mut facts = partitioned_delete_facts(read_scope);
    adjust(&mut facts);
    let (_table, winners) = table_winners(READ_VERSION, commits);
    relations.detect(&facts, &winners).map(outcome)
}

#[rstest]
#[case::winner_rule_before_earlier_occ_violation(
    vec![
        (7, vec![commit_info("DELETE"), remove(DELETED_FILE, true)]),
        (8, vec![commit_info("WRITE"), protocol()]),
    ],
    Ok(conflict(8, Some("WRITE"), Winner(WinnerRule::ProtocolChanged))),
)]
#[case::empty_winner_commit_before_later_winner_rule(
    vec![(7, vec![]), (8, vec![commit_info("WRITE"), protocol()])],
    Err(
        "Unsupported: Conflict detection read no action from the commit file of \
         version 7",
    ),
)]
#[case::winner_rule_before_later_manifest_commit(
    vec![
        (7, vec![commit_info("WRITE"), metadata()]),
        (8, vec![commit_info("WRITE"), manifest_checkpoint(8)]),
    ],
    Ok(conflict(7, Some("WRITE"), Winner(WinnerRule::MetadataChanged))),
)]
#[case::manifest_commit_before_earlier_occ_violation(
    vec![
        (7, vec![commit_info("DELETE"), remove(DELETED_FILE, true)]),
        (8, vec![commit_info("WRITE"), manifest_checkpoint(8)]),
    ],
    Err("Unsupported: Conflict detection does not support the manifest commit at version 8"),
)]
#[case::occ_violation_with_row_tracking_tombstone_in_winner(
    vec![(
        7,
        vec![
            commit_info("DELETE"),
            remove(DELETED_FILE, true),
            removed_domain(ROW_TRACKING_DOMAIN_NAME),
        ],
    )],
    Ok(conflict(7, Some("DELETE"), Occ(OccCheck::ReadDelete))),
)]
// A winner without `commitInfo` has a NULL operation, which breaks no winner rule.
#[case::winner_without_commit_info_conflicts_without_operation(
    vec![(7, vec![remove(DELETED_FILE, true)])],
    Ok(conflict(7, None, Occ(OccCheck::ReadDelete))),
)]
#[case::row_tracking_domain_without_mark_passes(
    vec![(7, vec![commit_info("WRITE"), domain(ROW_TRACKING_DOMAIN_NAME, "{}")])],
    Ok(None),
)]
#[case::row_tracking_tombstone_fails_detection(
    vec![(7, vec![commit_info("WRITE"), removed_domain(ROW_TRACKING_DOMAIN_NAME)])],
    Err("Unsupported: The winning commit at version 7 removes the `delta.rowTracking` domain"),
)]
fn check_order(
    #[case] commits: Vec<(Version, Vec<Value>)>,
    #[case] expected: Result<Option<Conflict>, &str>,
) {
    let scope = deleted_date_scope(&[DELETED_FILE]);
    let result = detect_delete_with(&scope, |_| {}, &commits);
    match expected {
        Ok(expected) => assert_eq!(result.unwrap(), expected),
        Err(message) => assert_result_error_with_message(result, message),
    }
}

#[rstest]
#[case::blind_append_passes_winner_that_adds_and_removes_files(&[], &[], None)]
#[case::blind_append_conflicts_with_txn_for_read_app_id(
    &[],
    &["app-a"],
    conflict(7, Some("DELETE"), Winner(WinnerRule::TxnConflict)),
)]
// T removes a file but passes `ReadScope::Nothing` and `rewrites_files = false`, which
// `check_winners` accepts after the input checks.
#[case::inconsistent_facts_still_run_delete_delete(
    &[DELETED_FILE],
    &[],
    conflict(7, Some("DELETE"), Occ(OccCheck::DeleteDelete)),
)]
fn loser_that_read_nothing(
    #[case] removed: &[&str],
    #[case] read_app_ids: &[&str],
    #[case] expected: Option<Conflict>,
) {
    let relations = TestRelations::new(removed, &[]);
    let scope = ReadScope::Nothing;
    let mut facts = partitioned_delete_facts(&scope);
    facts.rewrites_files = false;
    facts.read_app_ids = Vec::from_iter(read_app_ids.iter().map(|a| a.to_string()));
    let winner_actions = vec![
        commit_info("DELETE"),
        add("f7", DELETED_DATE),
        remove(DELETED_FILE, true),
        txn("app-a"),
    ];
    let (_table, winners) = table_winners(READ_VERSION, &[(7, winner_actions)]);
    let detection = relations.detect(&facts, &winners).unwrap();
    assert_eq!(outcome(detection), expected);
}

#[rstest]
#[case::write(UpdateTableOperation::Write, true)]
#[case::streaming_update(UpdateTableOperation::StreamingUpdate, true)]
#[case::delete(UpdateTableOperation::Delete, true)]
#[case::update(UpdateTableOperation::Update, true)]
#[case::merge(UpdateTableOperation::Merge, true)]
#[case::custom(UpdateTableOperation::Custom("CUSTOM OPERATION".to_string()), true)]
#[case::alter_table(UpdateTableOperation::AlterTable, false)]
#[case::optimize(UpdateTableOperation::Optimize, false)]
#[case::reorg(UpdateTableOperation::Reorg, false)]
fn operation_changes_data_as_delta_spark(
    #[case] operation: UpdateTableOperation,
    #[case] expected: bool,
) {
    assert_eq!(changes_data(&operation), expected);
}

#[test]
fn no_conflict_summarizes_every_winner_version() {
    let relations = TestRelations::new(&[DELETED_FILE], &[DELETED_FILE]);
    let scope = deleted_date_scope(&[DELETED_FILE]);
    let facts = partitioned_delete_facts(&scope);
    let commits = [
        (7, vec![commit_info("WRITE"), add("f7", OTHER_DATE)]),
        (
            8,
            vec![
                commit_info("DELETE"),
                remove("date=2026-10-02/part-b.parquet", true),
            ],
        ),
    ];
    let (_table, winners) = table_winners(READ_VERSION, &commits);
    let detection = relations.detect(&facts, &winners).unwrap();
    assert_eq!(outcome(detection), None);
    let summaries = winner_summaries(&facts, &winners);
    let expected = [
        fake_summary(7, "WRITE", false),
        fake_summary(8, "DELETE", false),
    ];
    assert_eq!(summaries, expected);
}

#[rstest]
#[case::table_snapshot_isolation(
    |facts: &mut LoserFacts| facts.isolation_level = IsolationLevel::SnapshotIsolation,
    vec![(7, vec![commit_info("WRITE"), add("f7", DELETED_DATE)])],
    "Unsupported: Conflict detection does not support the table isolation level SnapshotIsolation",
)]
#[case::manifest_commit_loser(
    |facts: &mut LoserFacts| facts.is_manifest_commit = true,
    vec![(7, vec![commit_info("WRITE"), add("f7", DELETED_DATE)])],
    "Unsupported: Conflict detection does not support a transaction that writes a manifest commit",
)]
fn invalid_loser_fails_detection(
    #[case] adjust: fn(&mut LoserFacts),
    #[case] commits: Vec<(Version, Vec<Value>)>,
    #[case] message: &str,
) {
    let scope = deleted_date_scope(&[DELETED_FILE]);
    assert_result_error_with_message(detect_delete_with(&scope, adjust, &commits), message);
}

#[test]
fn read_nothing_with_rewrites_fails_detection() {
    let commits = [(7, vec![commit_info("WRITE"), add("f7", DELETED_DATE)])];
    assert_result_error_with_message(
        detect_delete_with(&ReadScope::Nothing, |_| {}, &commits),
        "Invalid transaction state: A transaction that removes a file or updates a deletion vector \
         must declare the files that it read",
    );
}

// === Backfill winners ===

/// Runs detection for a T that only adds `t_adds` and reads nothing, against one winner at version
/// 7 with `operation` that adds `winner_adds`.
fn detect_add_overlap(operation: &str, winner_adds: &[&str], t_adds: &[&str]) -> Option<Conflict> {
    let relations = TestRelations::new(&[], &[]).with_added(t_adds);
    let scope = ReadScope::Nothing;
    let mut facts = partitioned_delete_facts(&scope);
    facts.rewrites_files = false;
    let mut actions = vec![commit_info(operation)];
    actions.extend(winner_adds.iter().map(|path| add(path, DELETED_DATE)));
    let (_table, winners) = table_winners(READ_VERSION, &[(7, actions)]);
    outcome(relations.detect(&facts, &winners).unwrap())
}

#[rstest]
#[case::backfill_re_adds_a_file_that_t_adds(
    ROW_TRACKING_BACKFILL_OPERATION,
    &["f1"],
    &["f1"],
    conflict(7, Some(ROW_TRACKING_BACKFILL_OPERATION), Winner(WinnerRule::BackfillConflict)),
)]
#[case::unbackfill_re_adds_a_file_that_t_adds(
    ROW_TRACKING_UNBACKFILL_OPERATION,
    &["f1"],
    &["f1"],
    conflict(7, Some(ROW_TRACKING_UNBACKFILL_OPERATION), Winner(WinnerRule::BackfillConflict)),
)]
#[case::backfill_and_t_with_only_new_files_passes(
    ROW_TRACKING_BACKFILL_OPERATION,
    &["f1"],
    &["f2"],
    None,
)]
#[case::write_winner_with_the_same_add_passes("WRITE", &["f1"], &["f1"], None)]
fn backfill_winner_conflicts_only_with_a_t_add_of_the_same_path(
    #[case] operation: &str,
    #[case] winner_adds: &[&str],
    #[case] t_adds: &[&str],
    #[case] expected: Option<Conflict>,
) {
    assert_eq!(detect_add_overlap(operation, winner_adds, t_adds), expected);
}
