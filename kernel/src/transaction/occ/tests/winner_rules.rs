//! The winner rules, over hand-built winner facts and T's facts.

use rstest::rstest;

use super::*;
use crate::transaction::conflict_view::DomainChange;
use crate::transaction::occ::ConflictKind::Winner;
use crate::transaction::occ::winner_rules::{
    ROW_TRACKING_BACKFILL_OPERATION, ROW_TRACKING_UNBACKFILL_OPERATION, ensure_no_manifest_commit,
    ensure_row_tracking_marks,
};
use crate::unit_test_utils::assert_result_error_with_message;

fn rule_at_7(operation: &str, rule: WinnerRule) -> Option<Conflict> {
    conflict(7, Some(operation), Winner(rule))
}

/// T's domain changes, each with a configuration.
fn txn_domains(names: &[&str]) -> Vec<DomainChange> {
    Vec::from_iter(names.iter().map(|name| DomainChange {
        domain: name.to_string(),
        configuration: Some("{}".into()),
    }))
}

/// A live domain action of each name, as a winner writes it.
fn live_domains(names: &[&str]) -> Vec<WinnerDomain> {
    Vec::from_iter(names.iter().map(|name| WinnerDomain {
        domain: name.to_string(),
        configuration: Some("{}".into()),
        removed: false,
    }))
}

/// A `delta.rowTracking` winner at `version` that writes a live domain with no high-water mark.
fn live_row_tracking(version: Version) -> WinnerFacts {
    let mut winner = fake_winner_facts(version, "WRITE", false);
    winner.domains = live_domains(&[ROW_TRACKING_DOMAIN_NAME]);
    winner
}

/// A winner at `version` that removes the `delta.rowTracking` domain.
fn removed_row_tracking(version: Version) -> WinnerFacts {
    let mut winner = fake_winner_facts(version, "WRITE", false);
    winner.domains = vec![WinnerDomain {
        domain: ROW_TRACKING_DOMAIN_NAME.into(),
        configuration: None,
        removed: true,
    }];
    winner
}

#[rstest]
#[case::protocol_fails(
    |w: &mut WinnerFacts| w.has_protocol = true,
    &[],
    &[],
    rule_at_7("WRITE", WinnerRule::ProtocolChanged),
)]
#[case::metadata_fails(
    |w: &mut WinnerFacts| w.has_metadata = true,
    &[],
    &[],
    rule_at_7("WRITE", WinnerRule::MetadataChanged),
)]
#[case::domain_written_by_both_fails(
    |w: &mut WinnerFacts| w.domains = live_domains(&["app.x"]),
    &["app.y", ROW_TRACKING_DOMAIN_NAME, "app.x"],
    &[],
    rule_at_7("WRITE", WinnerRule::DomainConflict),
)]
#[case::domain_tombstone_written_by_both_fails(
    |w: &mut WinnerFacts| {
        w.domains = vec![WinnerDomain {
            domain: "app.x".into(),
            configuration: None,
            removed: true,
        }];
    },
    &["app.x"],
    &[],
    rule_at_7("WRITE", WinnerRule::DomainConflict),
)]
#[case::domain_written_by_winner_only_passes(
    |w: &mut WinnerFacts| w.domains = live_domains(&["app.x"]),
    &["app.y"],
    &[],
    None,
)]
#[case::row_tracking_domain_on_both_sides_passes(
    |w: &mut WinnerFacts| w.domains = live_domains(&[ROW_TRACKING_DOMAIN_NAME]),
    &[ROW_TRACKING_DOMAIN_NAME],
    &[],
    None,
)]
#[case::txn_for_read_app_id_fails(
    |w: &mut WinnerFacts| w.app_ids = vec!["app-b".into()],
    &[],
    &["app-a", "app-b"],
    rule_at_7("WRITE", WinnerRule::TxnConflict),
)]
#[case::txn_for_other_app_id_passes(
    |w: &mut WinnerFacts| w.app_ids = vec!["app-a".into()],
    &[],
    &["app-b"],
    None,
)]
#[case::protocol_reported_before_metadata(
    |w: &mut WinnerFacts| {
        w.has_protocol = true;
        w.has_metadata = true;
    },
    &[],
    &[],
    rule_at_7("WRITE", WinnerRule::ProtocolChanged),
)]
#[case::domain_reported_before_txn(
    |w: &mut WinnerFacts| {
        w.domains = live_domains(&["app.x"]);
        w.app_ids = vec!["app-a".into()];
    },
    &["app.x"],
    &["app-a"],
    rule_at_7("WRITE", WinnerRule::DomainConflict),
)]
fn winner_rule(
    #[case] adjust: fn(&mut WinnerFacts),
    #[case] written_domains: &[&str],
    #[case] read_app_ids: &[&str],
    #[case] expected: Option<Conflict>,
) {
    let mut winner = fake_winner_facts(7, "WRITE", false);
    adjust(&mut winner);
    let mut txn = deleted_date_txn(READ_VERSION);
    txn.domain_changes = txn_domains(written_domains);
    txn.app_ids = Vec::from_iter(read_app_ids.iter().map(|app_id| app_id.to_string()));
    assert_eq!(first_winner_conflict(&[winner], &txn), expected);
}

#[test]
fn domain_written_by_both_fails() {
    let mut winner = fake_winner_facts(7, "WRITE", false);
    winner.domains = live_domains(&["app.x"]);
    let mut txn = deleted_date_txn(READ_VERSION);
    txn.domain_changes = txn_domains(&["app.x"]);
    assert_eq!(
        first_winner_conflict(&[winner], &txn),
        rule_at_7("WRITE", WinnerRule::DomainConflict)
    );
}

/// A winner at `version` with `operation`, after `adjust`.
fn winner_with(
    version: Version,
    operation: &str,
    adjust: impl FnOnce(&mut WinnerFacts),
) -> WinnerFacts {
    let mut winner = fake_winner_facts(version, operation, false);
    adjust(&mut winner);
    winner
}

#[rstest]
#[case::earliest_winner_rule_is_reported(
    vec![
        winner_with(7, "WRITE", |w| w.has_metadata = true),
        winner_with(8, "DELETE", |w| w.has_protocol = true),
    ],
    rule_at_7("WRITE", WinnerRule::MetadataChanged),
)]
#[case::rule_after_clean_winner_is_reported(
    vec![
        winner_with(7, "WRITE", |_| {}),
        winner_with(8, "DELETE", |w| w.has_protocol = true),
    ],
    conflict(8, Some("DELETE"), Winner(WinnerRule::ProtocolChanged)),
)]
// A winner with no `commitInfo` has no operation, and its metadata still breaks the rule.
#[case::metadata_winner_without_commit_info_has_no_operation(
    vec![winner_with(7, "WRITE", |w| {
        w.operation = None;
        w.has_metadata = true;
    })],
    conflict(7, None, Winner(WinnerRule::MetadataChanged)),
)]
fn first_winner_rule(#[case] winners: Vec<WinnerFacts>, #[case] expected: Option<Conflict>) {
    let txn = deleted_date_txn(READ_VERSION);
    assert_eq!(first_winner_conflict(&winners, &txn), expected);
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
    let mut winner = fake_winner_facts(7, "UPDATE SCHEMA", false);
    winner.has_metadata = true;
    winner.tags = Some(HashMap::from([(
        "delta.identity.schemaUpdate".into(),
        Some(tag.into()),
    )]));
    let mut txn = deleted_date_txn(READ_VERSION);
    txn.changes_metadata = changes_metadata;
    let expected = rule_at_7("UPDATE SCHEMA", WinnerRule::MetadataChanged).filter(|_| fails);
    assert_eq!(first_winner_conflict(&[winner], &txn), expected);
}

#[rstest]
#[case::backfill_fails_a_rewrite(ROW_TRACKING_BACKFILL_OPERATION, true)]
#[case::backfill_passes_without_a_rewrite(ROW_TRACKING_BACKFILL_OPERATION, false)]
#[case::unbackfill_fails_a_rewrite(ROW_TRACKING_UNBACKFILL_OPERATION, true)]
fn row_tracking_backfill_winner(#[case] operation: &str, #[case] rewrites_files: bool) {
    let winner = fake_winner_facts(7, operation, false);
    let mut txn = deleted_date_txn(READ_VERSION);
    txn.rewrites_files = rewrites_files;
    let expected = rule_at_7(operation, WinnerRule::BackfillConflict).filter(|_| rewrites_files);
    assert_eq!(first_winner_conflict(&[winner], &txn), expected);
}

#[rstest]
#[case::row_tracking_configurations_without_mark_in_two_winners(
    vec![live_row_tracking(7), live_row_tracking(8)],
    "Generic delta kernel error: Conflict detection could not read the rowIdHighWaterMark of the \
     `delta.rowTracking` domain in the winning commits at versions [7, 8]",
)]
#[case::row_tracking_tombstone(
    vec![removed_row_tracking(7)],
    "Unsupported: The winning commit at version 7 removes the `delta.rowTracking` domain",
)]
#[case::row_tracking_tombstone_reported_before_earlier_unreadable_mark(
    vec![live_row_tracking(7), removed_row_tracking(8)],
    "Unsupported: The winning commit at version 8 removes the `delta.rowTracking` domain",
)]
fn row_tracking_mark_check(#[case] winners: Vec<WinnerFacts>, #[case] message: &str) {
    assert_result_error_with_message(ensure_row_tracking_marks(&winners), message);
}

#[test]
fn live_row_tracking_with_mark_passes() {
    let mut winner = live_row_tracking(7);
    winner.domains[0].configuration = Some(r#"{"rowIdHighWaterMark":1099}"#.into());
    ensure_row_tracking_marks(&[winner]).unwrap();
}

#[test]
fn removed_other_domain_passes_row_tracking_check() {
    let mut winner = fake_winner_facts(7, "WRITE", false);
    winner.domains = vec![WinnerDomain {
        domain: "app.x".into(),
        configuration: None,
        removed: true,
    }];
    ensure_row_tracking_marks(&[winner]).unwrap();
}

#[test]
fn manifest_commit_winner_fails_the_check() {
    let mut winner = fake_winner_facts(7, "WRITE", false);
    winner.is_manifest_commit = true;
    assert_result_error_with_message(
        ensure_no_manifest_commit(&[winner]),
        "Unsupported: Conflict detection does not support the manifest commit at version 7",
    );
}
