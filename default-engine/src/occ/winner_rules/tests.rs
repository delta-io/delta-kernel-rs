use delta_kernel::arrow::error::ArrowError;
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::expressions::MapToStructOptions;
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::{KernelError, KernelResult, Version};
use rstest::rstest;
use serde_json::{Value, json};
use strum::IntoEnumIterator;

use super::*;
use crate::occ::checks::{
    ensure_no_manifest_commit, ensure_no_row_tracking_removal, ensure_supported_txn,
};
use crate::occ::test_support::{
    WinnerTable, commit_info, domain, manifest_checkpoint, metadata, path_rows, protocol,
    removed_domain, txn, with_removed,
};
use crate::occ::{ReadScope, Reads};

fn assert_unsupported(result: KernelResult<()>) {
    let error = result.unwrap_err();
    let unsupported = matches!(error.without_backtrace(), KernelError::Unsupported(_));
    assert!(unsupported);
}

/// The first winner rule that the winners of `commits` break for a T that `configure` builds on
/// the read snapshot, as `(version, rule)`.
fn first_rule_for(
    commits: &[(Version, Vec<Value>)],
    configure: impl FnOnce(TxnInputs) -> TxnInputs,
) -> Option<(Version, WinnerRule)> {
    let table = WinnerTable::new(commits);
    let facts = table.facts();
    let txn = configure(TxnInputs::new(table.read(), UpdateTableOperation::Write).unwrap());
    let winner_files = table
        .view()
        .winner_file_changes(&MapToStructOptions::default())
        .unwrap();
    let overlaps =
        add_overlap_versions(&SyncPlanExecutor::default(), winner_files, &facts, &txn).unwrap();
    first_winner_rule(&facts, &txn, &overlaps).map(|(winner, rule)| (winner.version, rule))
}

/// The first winner rule for a T that writes `written_domains` and reads and writes `app_ids`.
fn first_rule(
    commits: &[(Version, Vec<Value>)],
    written_domains: &[&str],
    app_ids: &[&str],
) -> Option<(Version, WinnerRule)> {
    first_rule_for(commits, |txn| {
        txn.with_written_domains(written_domains.iter().copied())
            .with_reads(Reads::new(ReadScope::WholeTable).with_app_ids(app_ids.iter().copied()))
            .with_written_app_ids(app_ids.iter().copied())
    })
}

#[rstest]
#[case::read_only(&["app"], &[], Some((1, WinnerRule::TxnConflict)))]
#[case::write_only(&[], &["app"], Some((1, WinnerRule::TxnConflict)))]
#[case::unrelated_read(&["other"], &[], None)]
#[case::unrelated_write(&[], &["other"], None)]
fn winner_txn_conflicts_with_read_or_written_app_id(
    #[case] read_ids: &[&str],
    #[case] written_ids: &[&str],
    #[case] expected: Option<(Version, WinnerRule)>,
) {
    let actual = first_rule_for(&[(1, vec![commit_info("WRITE"), txn("app")])], |inputs| {
        let reads = Reads::new(ReadScope::Nothing).with_app_ids(read_ids.iter().copied());
        inputs
            .with_reads(reads)
            .with_written_app_ids(written_ids.iter().copied())
    });
    assert_eq!(actual, expected);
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
    let actual = first_winner_rule(&facts, &txn, &[]).map(|(w, rule)| (w.version, rule));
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
    let actual = first_winner_rule(&facts, &txn, &[]).map(|(w, rule)| (w.version, rule));
    assert_eq!(actual, Some((1, WinnerRule::MetadataChanged)));
}

#[test]
fn malformed_metadata_fails_in_winner_facts_not_as_a_rule() {
    // The winner's `metaData` lacks its required fields. The executor can't read it, so the facts
    // fail.
    let table = WinnerTable::new(&[(
        1,
        vec![
            commit_info("WRITE"),
            json!({"metaData": {"id": "test-table"}}),
        ],
    )]);
    let error = table.try_facts().unwrap_err();
    let json_error = matches!(
        error.without_backtrace(),
        KernelError::Arrow(ArrowError::JsonError(_))
    );
    assert!(json_error, "unexpected error: {error:?}");
}

const BACKFILL_CONFLICT: Option<(Version, WinnerRule)> = Some((1, WinnerRule::BackfillConflict));

#[rstest]
#[case::backfill_fails_a_rewrite("ROW TRACKING BACKFILL", true, BACKFILL_CONFLICT)]
#[case::backfill_passes_without_a_rewrite("ROW TRACKING BACKFILL", false, None)]
#[case::unbackfill_fails_a_rewrite("ROW TRACKING UNBACKFILL", true, BACKFILL_CONFLICT)]
fn row_tracking_backfill_winner(
    #[case] operation: &str,
    #[case] rewrites_files: bool,
    #[case] expected: Option<(Version, WinnerRule)>,
) {
    let actual = first_rule_for(&[(1, vec![commit_info(operation)])], |txn| {
        if rewrites_files {
            with_removed(txn, &["x.parquet"])
        } else {
            txn
        }
    });
    assert_eq!(actual, expected);
}

#[rstest]
#[case::backfill_matching("ROW TRACKING BACKFILL", "winner.parquet", BACKFILL_CONFLICT)]
#[case::backfill_disjoint("ROW TRACKING BACKFILL", "other.parquet", None)]
#[case::unbackfill_matching("ROW TRACKING UNBACKFILL", "winner.parquet", BACKFILL_CONFLICT)]
#[case::unbackfill_disjoint("ROW TRACKING UNBACKFILL", "other.parquet", None)]
fn backfill_added_file_conflicts_only_when_paths_match(
    #[case] operation: &str,
    #[case] txn_path: &str,
    #[case] expected: Option<(Version, WinnerRule)>,
) {
    let winner_add = json!({"add": {
        "path": "winner.parquet",
        "partitionValues": {"date": "2026-10-01"},
        "size": 1,
        "modificationTime": 0,
        "dataChange": true,
    }});
    let actual = first_rule_for(&[(1, vec![commit_info(operation), winner_add])], |txn| {
        let batch = path_rows(&[Some(txn_path)]);
        txn.with_added_files(&batch).unwrap()
    });
    assert_eq!(actual, expected);
}

#[rstest]
#[case::manifest_commit(vec![(1, vec![commit_info("WRITE"), manifest_checkpoint(1)])])]
#[case::manifest_commit_after_clean_winner(vec![
    (1, vec![commit_info("WRITE")]),
    (2, vec![commit_info("WRITE"), manifest_checkpoint(2)]),
])]
fn manifest_commit_check(#[case] commits: Vec<(Version, Vec<Value>)>) {
    let table = WinnerTable::new(&commits);
    let result = ensure_no_manifest_commit(&table.facts());
    assert_unsupported(result);
}

#[test]
fn removed_row_tracking_domain_fails_removal_check() {
    let table = WinnerTable::new(&[(
        1,
        vec![commit_info("WRITE"), removed_domain(ROW_TRACKING_DOMAIN)],
    )]);
    let result = ensure_no_row_tracking_removal(&table.facts());
    assert_unsupported(result);
}

#[test]
fn live_row_tracking_domain_and_removed_other_domain_pass_removal_check() {
    // GIVEN a winner at version 1 that writes the live row-tracking domain, and a winner at version
    // 2 that removes another domain
    let table = WinnerTable::new(&[
        (
            1,
            vec![commit_info("WRITE"), domain(ROW_TRACKING_DOMAIN, "{}")],
        ),
        (2, vec![commit_info("WRITE"), removed_domain("app.x")]),
    ]);
    // THEN the removal check passes, because no winner removes the row-tracking domain
    ensure_no_row_tracking_removal(&table.facts()).unwrap();
}

#[test]
fn snapshot_isolation_table_fails_the_txn_check() {
    let table =
        WinnerTable::with_isolation_level("SnapshotIsolation", &[(1, vec![commit_info("WRITE")])]);
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::Write).unwrap();
    let result = ensure_supported_txn(&txn);
    assert_unsupported(result);
}

#[test]
fn txn_writing_a_manifest_commit_fails_the_txn_check() {
    let table = WinnerTable::new(&[(1, vec![commit_info("WRITE")])]);
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::Write)
        .unwrap()
        .with_manifest_commit(true);
    let result = ensure_supported_txn(&txn);
    assert_unsupported(result);
}

#[test]
fn serializable_txn_passes_the_txn_check() {
    let table = WinnerTable::new(&[(1, vec![commit_info("WRITE")])]);
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::Write).unwrap();
    ensure_supported_txn(&txn).unwrap();
}

/// `ALL` lists every variant, in declaration order, so a new variant must be added to it.
#[test]
fn winner_rule_all_lists_every_rule_once_in_order() {
    let every_rule: Vec<WinnerRule> = WinnerRule::iter().collect();
    assert_eq!(WinnerRule::ALL.to_vec(), every_rule);
}
