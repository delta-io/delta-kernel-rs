use rstest::rstest;

use super::*;
use crate::transaction::occ::winner_facts::ensure_winner_versions;
use crate::transaction::occ::winner_rules::{ensure_no_manifest_commit, ensure_row_tracking_marks};
use crate::unit_test_utils::assert_result_error_with_message;

/// The facts of the winners in `commits`, read from their commit files.
fn facts_of(commits: &[(Version, Vec<Value>)]) -> Vec<WinnerFacts> {
    let (_table, winners) = table_winners(READ_VERSION, commits);
    try_winner_facts(&winners).unwrap()
}

#[rstest]
#[case::commit_info_fields(
    vec![line(Action::CommitInfo(CommitInfo {
        is_blind_append: Some(true),
        in_commit_timestamp: Some(1_700_000_000_000),
        ..base_commit_info("WRITE")
    }))],
    (Some("WRITE"), Some(true), Some(1_700_000_000_000)),
)]
#[case::commit_info_without_blind_append(
    vec![line(Action::CommitInfo(CommitInfo {
        is_blind_append: None,
        ..base_commit_info("WRITE")
    }))],
    (Some("WRITE"), None, None),
)]
#[case::missing_commit_info(vec![remove("a.parquet", true)], (None, None, None))]
fn winner_facts_read_commit_info(
    #[case] actions: Vec<Value>,
    #[case] expected: (Option<&str>, Option<bool>, Option<i64>),
) {
    let facts = facts_of(&[(7, actions)]);
    let winner = &facts[0];
    let commit_info = (
        winner.operation.as_deref(),
        winner.is_blind_append,
        winner.in_commit_timestamp,
    );
    assert_eq!((winner.version, commit_info), (7, expected));
}

#[test]
fn winner_facts_match_winners_with_several_actions() {
    let facts = facts_of(&[
        (7, vec![commit_info("WRITE"), remove("a.parquet", true)]),
        (8, vec![remove("b.parquet", true), commit_info("DELETE")]),
    ]);
    let operations = Vec::from_iter(facts.iter().map(|w| (w.version, w.operation.as_deref())));
    assert_eq!(operations, [(7, Some("WRITE")), (8, Some("DELETE"))]);
}

#[test]
fn winner_versions_must_match_the_winners_that_were_read() {
    assert_result_error_with_message(
        ensure_winner_versions(&[7, 8], &[fake_winner(7)]),
        "Internal error The facts plan returned rows for versions [7, 8], but the winning commits \
         are at versions [7]",
    );
}

#[test]
fn empty_winner_commit_fails_winner_facts_check() {
    let (_table, winners) = table_winners(
        READ_VERSION,
        &[
            (7, vec![commit_info("WRITE")]),
            (8, vec![]),
            (9, vec![commit_info("WRITE")]),
        ],
    );
    assert_result_error_with_message(
        try_winner_facts(&winners),
        "Generic delta kernel error: Conflict detection read no action from the commit file of \
         version 8",
    );
}

#[test]
fn winner_with_several_commit_infos_fails_winner_facts_check() {
    let (_table, winners) = table_winners(
        READ_VERSION,
        &[
            (7, vec![commit_info("WRITE")]),
            (
                8,
                vec![
                    commit_info("DELETE"),
                    line(Action::CommitInfo(CommitInfo {
                        timestamp: Some(0),
                        ..Default::default()
                    })),
                ],
            ),
        ],
    );
    assert_result_error_with_message(
        try_winner_facts(&winners),
        "Generic delta kernel error: Conflict detection can't check the winning commits at \
         versions [8], because each has more than one `commitInfo` action",
    );
}

#[test]
fn row_tracking_mark_comes_only_from_live_row_tracking_domain() {
    let actions = vec![
        commit_info("WRITE"),
        domain("app.x", "{not json"),
        row_tracking(1099),
    ];
    let facts = facts_of(&[(7, actions)]);
    assert_eq!(facts[0].row_id_high_water_mark().unwrap(), Some(1099));
    assert!(facts[0].writes_row_tracking());
    assert!(!facts[0].removes_row_tracking());
    ensure_no_manifest_commit(&facts).unwrap();
    ensure_row_tracking_marks(&facts).unwrap();
}

#[test]
fn malformed_row_tracking_configuration_fails_when_the_mark_is_read() {
    let (_table, winners) = table_winners(
        READ_VERSION,
        &[
            (7, vec![commit_info("WRITE"), row_tracking(1099)]),
            (
                8,
                vec![
                    commit_info("WRITE"),
                    domain(ROW_TRACKING_DOMAIN_NAME, "{not json"),
                ],
            ),
        ],
    );
    let facts = try_winner_facts(&winners).unwrap();
    assert_result_error_with_message(
        facts[1].row_id_high_water_mark(),
        "The `delta.rowTracking` configuration of the winning commit at version 8 is malformed",
    );
    assert_result_error_with_message(
        ensure_row_tracking_marks(&facts),
        "The `delta.rowTracking` configuration of the winning commit at version 8 is malformed",
    );
}

#[test]
fn metadata_action_without_required_fields_is_metadata() {
    // The typed helpers always fill the required fields of `metaData`, so the test writes the JSON.
    let facts = facts_of(&[(7, vec![json!({"metaData": {"id": "test-table"}})])]);
    assert!(facts[0].has_metadata);
}

#[test]
fn removed_row_tracking_domain_is_a_removal_not_a_write() {
    let facts = facts_of(&[(
        7,
        vec![
            commit_info("WRITE"),
            removed_domain(ROW_TRACKING_DOMAIN_NAME),
        ],
    )]);
    assert!(facts[0].removes_row_tracking());
    assert!(!facts[0].writes_row_tracking());
}

#[test]
fn winners_without_txn_id_or_commit_info_pass_the_winner_scan() -> KernelResult<()> {
    let (_table, winners) = table_winners(
        READ_VERSION,
        &[
            (7, vec![commit_info("WRITE")]),
            (8, vec![remove("a.parquet", true)]),
        ],
    );
    let facts = try_winner_facts(&winners)?;
    assert_eq!(facts.len(), 2);
    Ok(())
}

#[rstest]
#[case::number(json!(5), "5")]
#[case::boolean(json!(true), "true")]
fn number_or_boolean_txn_id_reads_as_its_json_text(
    #[case] txn_id: Value,
    #[case] expected: &str,
) -> KernelResult<()> {
    let (_table, winners) = table_winners(
        READ_VERSION,
        &[(
            7,
            vec![json!({"commitInfo": {"operation": "WRITE", "txnId": txn_id}})],
        )],
    );
    let facts = try_winner_facts(&winners)?;
    let txn_ids = Vec::from_iter(facts.iter().map(|fact| fact.txn_id.as_deref()));
    assert_eq!(txn_ids, [Some(expected)]);
    Ok(())
}

#[rstest]
#[case::object(json!({"id": "a"}))]
#[case::array(json!(["a"]))]
fn object_or_array_txn_id_fails_the_winner_scan(#[case] txn_id: Value) {
    let (_table, winners) = table_winners(
        READ_VERSION,
        &[(
            7,
            vec![json!({"commitInfo": {"operation": "WRITE", "txnId": txn_id}})],
        )],
    );
    assert_result_error_with_message(try_winner_facts(&winners), "expected string");
}

#[rstest]
#[case::number(json!(5), "5")]
#[case::boolean(json!(true), "true")]
fn landed_check_reads_a_number_or_boolean_txn_id_as_its_json_text(
    #[case] txn_id: Value,
    #[case] expected: &str,
) -> KernelResult<()> {
    let (_table, winners) = table_winners(
        READ_VERSION,
        &[(
            7,
            vec![json!({"commitInfo": {"operation": "WRITE", "txnId": txn_id}})],
        )],
    );
    let executor = SyncPlanExecutor::default().get_scoped();
    let commit_infos = read_winner_txn_id(&executor, &winners[0])?;
    assert_eq!(commit_infos.landed_version(expected)?, Some(7));
    Ok(())
}

#[rstest]
#[case::object(json!({"id": "a"}))]
#[case::array(json!(["a"]))]
fn landed_check_fails_on_an_object_or_array_txn_id(#[case] txn_id: Value) {
    let (_table, winners) = table_winners(
        READ_VERSION,
        &[(
            7,
            vec![json!({"commitInfo": {"operation": "WRITE", "txnId": txn_id}})],
        )],
    );
    let executor = SyncPlanExecutor::default().get_scoped();
    assert_result_error_with_message(
        read_winner_txn_id(&executor, &winners[0]),
        "expected string",
    );
}

#[test]
fn landed_winner_with_two_commit_infos_fails() -> KernelResult<()> {
    let (_table, winners) = table_winners(
        READ_VERSION,
        &[(
            7,
            vec![
                json!({"commitInfo": {"operation": "WRITE", "txnId": "t"}}),
                commit_info("WRITE"),
            ],
        )],
    );
    let executor = SyncPlanExecutor::default().get_scoped();
    let commit_infos = read_winner_txn_id(&executor, &winners[0])?;
    assert_result_error_with_message(
        commit_infos.landed_version("t"),
        "more than one `commitInfo` action",
    );
    Ok(())
}
