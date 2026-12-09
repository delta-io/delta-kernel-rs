use delta_kernel::Version;
use delta_kernel::transaction::UpdateTableOperation;
use rstest::rstest;
use serde_json::{Value, json};
use test_utils::assert_result_error_with_message;

use super::*;
use crate::occ::test_support::{
    WinnerTable, commit_info, domain, metadata, protocol, removed_domain, test_engine, txn,
};
use crate::occ::{ReadScope, Reads};

/// The rule that the first winner of `commits` breaks for a T that writes `written_domains` and
/// reads and writes `app_ids`, as `(version, rule)`.
fn first_rule(
    commits: &[(Version, Vec<Value>)],
    written_domains: &[&str],
    app_ids: &[&str],
) -> Option<(Version, WinnerRule)> {
    let table = WinnerTable::new(commits);
    let facts = table.facts();
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::Write)
        .unwrap()
        .with_written_domains(written_domains.iter().copied())
        .with_reads(Reads::new(ReadScope::WholeTable).with_app_ids(app_ids.iter().copied()))
        .with_written_app_ids(app_ids.iter().copied());
    first_winner_rule(&facts, &txn).map(|(winner, rule)| (winner.version, rule))
}

#[rstest]
#[case::protocol_fails(vec![protocol()], &[], &[], Some((1, WinnerRule::ProtocolChanged)))]
#[case::metadata_fails(vec![metadata()], &[], &[], Some((1, WinnerRule::MetadataChanged)))]
#[case::domain_written_by_both_fails(
    vec![domain("app.x", "{}")],
    &["app.y", ROW_TRACKING_DOMAIN, "app.x"],
    &[],
    Some((1, WinnerRule::DomainConflict)),
)]
#[case::domain_tombstone_written_by_both_fails(
    vec![removed_domain("app.x")],
    &["app.x"],
    &[],
    Some((1, WinnerRule::DomainConflict)),
)]
#[case::domain_written_by_winner_only_passes(vec![domain("app.x", "{}")], &["app.y"], &[], None)]
#[case::row_tracking_domain_on_both_sides_passes(
    vec![domain(ROW_TRACKING_DOMAIN, r#"{"rowIdHighWaterMark":1099}"#)],
    &[ROW_TRACKING_DOMAIN],
    &[],
    None,
)]
#[case::txn_for_read_app_id_fails(
    vec![txn("app-b")],
    &[],
    &["app-a", "app-b"],
    Some((1, WinnerRule::TxnConflict)),
)]
#[case::txn_for_other_app_id_passes(vec![txn("app-a")], &[], &["app-b"], None)]
#[case::protocol_reported_before_metadata(
    vec![protocol(), metadata()],
    &[],
    &[],
    Some((1, WinnerRule::ProtocolChanged)),
)]
#[case::domain_reported_before_txn(
    vec![domain("app.x", "{}"), txn("app-a")],
    &["app.x"],
    &["app-a"],
    Some((1, WinnerRule::DomainConflict)),
)]
fn winner_rule_breaks_one_winner(
    #[case] actions: Vec<Value>,
    #[case] written_domains: &[&str],
    #[case] app_ids: &[&str],
    #[case] expected: Option<(Version, WinnerRule)>,
) {
    let mut winner = vec![commit_info("WRITE")];
    winner.extend(actions);
    assert_eq!(
        first_rule(&[(1, winner)], written_domains, app_ids),
        expected
    );
}

#[rstest]
#[case::earliest_winner_rule_is_reported(
    vec![
        (1, vec![commit_info("WRITE"), metadata()]),
        (2, vec![commit_info("DELETE"), protocol()]),
    ],
    Some((1, WinnerRule::MetadataChanged)),
)]
#[case::rule_after_clean_winner_is_reported(
    vec![
        (1, vec![commit_info("WRITE")]),
        (2, vec![commit_info("DELETE"), protocol()]),
    ],
    Some((2, WinnerRule::ProtocolChanged)),
)]
#[case::no_winner_breaks_a_rule(vec![(1, vec![commit_info("WRITE")])], None)]
fn first_winner_rule_is_the_earliest_version(
    #[case] commits: Vec<(Version, Vec<Value>)>,
    #[case] expected: Option<(Version, WinnerRule)>,
) {
    assert_eq!(first_rule(&commits, &[], &[]), expected);
}

#[rstest]
#[case::identity_only_passes_without_metadata_change("true", false, false)]
#[case::identity_only_fails_with_metadata_change("true", true, true)]
#[case::non_canonical_case_tag_is_not_identity_only("TRUE", false, true)]
fn identity_only_metadata_winner(
    #[case] tag: &str,
    #[case] changes_metadata: bool,
    #[case] fails: bool,
) {
    // GIVEN a winner that is an `UPDATE SCHEMA` with the case's tag value, and that changes
    // metadata
    let info = json!({"commitInfo": {
        "timestamp": 0,
        "operation": "UPDATE SCHEMA",
        "tags": {"delta.identity.schemaUpdate": tag},
    }});
    let table = WinnerTable::new(&[(1, vec![info, metadata()])]);
    let facts = table.facts();
    // WHEN T changes metadata only if the case says so
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::Write)
        .unwrap()
        .with_changed_metadata(changes_metadata);
    // THEN the winner breaks `MetadataChanged` unless its tag is the canonical identity value and
    // T changes no metadata
    let expected = fails.then_some((1, WinnerRule::MetadataChanged));
    let actual = first_winner_rule(&facts, &txn).map(|(w, rule)| (w.version, rule));
    assert_eq!(actual, expected);
}

#[test]
fn identity_only_winner_that_changes_partition_columns_fails() {
    // GIVEN an identity-only winner that makes the table unpartitioned
    let info = json!({"commitInfo": {
        "timestamp": 0,
        "operation": "UPDATE SCHEMA",
        "tags": {"delta.identity.schemaUpdate": "true"},
    }});
    let mut unpartitioned = metadata();
    unpartitioned["metaData"]["partitionColumns"] = json!([]);
    let table = WinnerTable::new(&[(1, vec![info, unpartitioned])]);
    let facts = table.facts();
    // WHEN T changes no metadata
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::Write)
        .unwrap()
        .with_changed_metadata(false);
    // THEN the winner conflicts on its metadata
    let actual = first_winner_rule(&facts, &txn).map(|(w, rule)| (w.version, rule));
    assert_eq!(actual, Some((1, WinnerRule::MetadataChanged)));
}

#[test]
fn malformed_metadata_fails_in_winner_facts_not_as_a_rule() {
    // The winner's `metaData` lacks its required fields. Kernel can't read it, so the facts fail.
    let table = WinnerTable::new(&[(
        1,
        vec![
            commit_info("WRITE"),
            json!({"metaData": {"id": "test-table"}}),
        ],
    )]);
    assert_result_error_with_message(
        table.view().winner_facts(&test_engine()),
        "The winning commit at version 1 is malformed",
    );
}
