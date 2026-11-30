use rstest::rstest;

use super::*;
use crate::transaction::occ::ConflictKind::{Occ, Winner};
use crate::unit_test_utils::assert_result_error_with_message;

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
        "Generic delta kernel error: Conflict detection read no action from the commit file of \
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
#[case::occ_violation_before_row_tracking_tombstone(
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
#[case::unreadable_row_tracking_mark_without_other_conflict(
    vec![(7, vec![commit_info("WRITE"), domain(ROW_TRACKING_DOMAIN_NAME, "{}")])],
    Err(
        "Conflict detection could not read the rowIdHighWaterMark of the `delta.rowTracking` \
         domain in the winning commits at versions [7]",
    ),
)]
#[case::row_tracking_tombstone_without_other_conflict(
    vec![(7, vec![commit_info("WRITE"), removed_domain(ROW_TRACKING_DOMAIN_NAME)])],
    Err("Unsupported: The winning commit at version 7 removes the `delta.rowTracking` domain"),
)]
fn check_order(
    #[case] commits: Vec<(Version, Vec<Value>)>,
    #[case] expected: Result<Option<Conflict>, &str>,
) {
    let result = detect_with(|_| {}, &commits, &[DELETED_FILE], &[DELETED_FILE]);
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
// T removes a file but reads nothing and doesn't rewrite files, which `detect_conflicts` accepts.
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
    let mut facts = deleted_date_txn(READ_VERSION);
    facts.has_read_files = false;
    facts.read_predicate = None;
    facts.rewrites_files = false;
    facts.app_ids = Vec::from_iter(read_app_ids.iter().map(|a| a.to_string()));
    let winner_actions = vec![
        commit_info("DELETE"),
        add("f7", DELETED_DATE),
        remove(DELETED_FILE, true),
        txn("app-a"),
    ];
    let view = FakeView::new(&[(7, winner_actions)], facts, removed, &[]).unwrap();
    assert_eq!(view.detect().unwrap(), expected);
}

#[test]
fn detect_conflicts_without_winners_has_no_conflict() {
    let view = FakeView::new(
        &[],
        deleted_date_txn(READ_VERSION),
        &[DELETED_FILE],
        &[DELETED_FILE],
    )
    .unwrap();
    assert_eq!(view.detect().unwrap(), None);
}

#[test]
fn no_conflict_for_winners_that_pass_every_check() {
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
    let view = FakeView::new(
        &commits,
        deleted_date_txn(READ_VERSION),
        &[DELETED_FILE],
        &[DELETED_FILE],
    )
    .unwrap();
    assert_eq!(
        view.detect().unwrap(),
        conflict(7, Some("WRITE"), Occ(OccCheck::ReadAppend))
    );
}

#[test]
fn serializable_predicate_without_read_files_conflicts_with_matching_add() {
    // T reads through its predicate but stages no read file. Its add-only changes keep
    // Serializable, so read-append checks the winner add that matches the predicate.
    let mut facts = deleted_date_txn(READ_VERSION);
    facts.isolation_level = IsolationLevel::Serializable;
    facts.has_read_files = false;
    facts.rewrites_files = false;
    facts.stages_adds = true;
    let commits = [(7, vec![commit_info("WRITE"), add("f7", DELETED_DATE)])];
    let view = FakeView::new(&commits, facts, &[], &[]).unwrap();
    assert_eq!(
        view.detect().unwrap(),
        conflict(7, Some("WRITE"), Occ(OccCheck::ReadAppend))
    );
}

#[rstest]
#[case::no_other_actions_downgrades_to_snapshot_isolation(|_: &mut TxnFacts| {}, None)]
#[case::changes_protocol_keeps_serializable(
    |facts: &mut TxnFacts| facts.changes_protocol = true,
    conflict(7, Some("WRITE"), Occ(OccCheck::ReadAppend)),
)]
#[case::txn_app_id_keeps_serializable(
    |facts: &mut TxnFacts| facts.app_ids = vec!["app-a".into()],
    conflict(7, Some("WRITE"), Occ(OccCheck::ReadAppend)),
)]
fn other_actions_keep_serializable_isolation(
    #[case] adjust: fn(&mut TxnFacts),
    #[case] expected: Option<Conflict>,
) {
    // A T that changes no data drops to SnapshotIsolation, unless it writes other actions.
    let mut facts = deleted_date_txn(READ_VERSION);
    facts.isolation_level = IsolationLevel::Serializable;
    facts.has_read_files = false;
    facts.read_predicate = Some(equals("date", date(DELETED_DATE)));
    facts.rewrites_files = false;
    facts.data_change = false;
    adjust(&mut facts);
    let commits = [(7, vec![commit_info("WRITE"), add("f7", DELETED_DATE)])];
    let view = FakeView::new(&commits, facts, &[], &[]).unwrap();
    assert_eq!(view.detect().unwrap(), expected);
}

#[rstest]
#[case::gap(&[7, 9])]
#[case::first_winner_after_checked_version_plus_one(&[8, 9])]
#[case::first_winner_at_checked_version(&[6, 7])]
fn winner_versions_must_follow_checked_version(#[case] versions: &[Version]) {
    let winners = Vec::from_iter(
        versions
            .iter()
            .map(|&version| fake_winner_facts(version, "WRITE", false)),
    );
    // The check fails before it reads a commit file, so the winners have no commit files.
    let view = FakeView {
        _table: tempfile::tempdir().unwrap(),
        winners,
        winning_commits: Vec::from_iter(versions.iter().map(|&version| fake_winner(version))),
        txn: deleted_date_txn(READ_VERSION),
        txn_file_changes: vec![removed_file_row(DELETED_FILE)],
        txn_read_files: vec![vec![DELETED_FILE.into()]],
    };
    assert_result_error_with_message(
        view.detect(),
        &format!(
            "Internal error Winning commits {versions:?} must start at checked version 6 + 1 with \
             no version gap"
        ),
    );
}

#[rstest]
#[case::table_snapshot_isolation(
    |facts: &mut TxnFacts| facts.isolation_level = IsolationLevel::SnapshotIsolation,
    vec![(7, vec![commit_info("WRITE"), add("f7", DELETED_DATE)])],
    "Unsupported: Conflict detection does not support the table isolation level SnapshotIsolation",
)]
#[case::read_nothing_with_rewrites(
    |facts: &mut TxnFacts| {
        facts.has_read_files = false;
        facts.read_predicate = None;
    },
    vec![(7, vec![commit_info("WRITE"), add("f7", DELETED_DATE)])],
    "Invalid transaction state: A transaction that removes or re-adds files must pass the files \
     that it read",
)]
fn invalid_loser_fails_detection(
    #[case] adjust: fn(&mut TxnFacts),
    #[case] commits: Vec<(Version, Vec<Value>)>,
    #[case] message: &str,
) {
    let result = detect_with(adjust, &commits, &[DELETED_FILE], &[DELETED_FILE]);
    assert_result_error_with_message(result, message);
}

#[test]
fn manifest_commit_loser_fails_ensure_supported_loser() {
    // `TxnFacts` can't express a manifest commit, so the check runs on `LoserFacts` directly.
    let mut facts = LoserFacts::new(&deleted_date_txn(READ_VERSION), ReadScope::WholeTable);
    facts.is_manifest_commit = true;
    assert_result_error_with_message(
        ensure_supported_loser(&facts),
        "Unsupported: Conflict detection does not support a transaction that writes a manifest \
         commit",
    );
}
