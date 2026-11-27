use rstest::rstest;

use super::*;
use crate::unit_test_utils::assert_result_error_with_message;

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
