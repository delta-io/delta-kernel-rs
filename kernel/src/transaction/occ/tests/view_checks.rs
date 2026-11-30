use rstest::rstest;

use super::*;
use crate::expressions::{Predicate, col};
use crate::transaction::occ::ConflictKind::Occ;
use crate::transaction::occ::view_checks::select_read_append_versions;
use crate::transaction::occ::winner_rules::{
    ROW_TRACKING_BACKFILL_OPERATION, ROW_TRACKING_UNBACKFILL_OPERATION,
};

/// The first file-level violation of the default T, which reads and removes `DELETED_FILE`, after
/// `adjust`.
fn delete_conflict(
    adjust: impl FnOnce(&mut TxnFacts),
    commits: &[(Version, Vec<Value>)],
) -> Option<Conflict> {
    detect_with(adjust, commits, &[DELETED_FILE], &[DELETED_FILE]).unwrap()
}

fn write_at_7(check: OccCheck) -> Option<Conflict> {
    conflict(7, Some("WRITE"), Occ(check))
}

// === File checks ===

#[rstest]
#[case::add_without_data_change_in_deleted_partition_fails(
    vec![
        commit_info("WRITE"),
        line(Action::Add(Add { data_change: false, ..base_add("f7", &[("date", DELETED_DATE)]) })),
    ],
    Some("WRITE"),
)]
#[case::add_without_commit_info_fails_with_no_operation(vec![add("f7", DELETED_DATE)], None)]
fn add_in_read_partition_fails_read_append(
    #[case] actions: Vec<Value>,
    #[case] operation: Option<&str>,
) {
    let result = delete_conflict(|_| {}, &[(7, actions)]);
    assert_eq!(result, conflict(7, operation, Occ(OccCheck::ReadAppend)));
}

#[test]
fn write_serializable_passes_blind_append_in_read_partition() {
    let mut blind_append = base_commit_info("WRITE");
    blind_append.is_blind_append = Some(true);
    let blind_append = line(Action::CommitInfo(blind_append));
    let commits = [
        (7, vec![blind_append, add("f7", DELETED_DATE)]),
        (8, vec![commit_info("WRITE"), add("f8", OTHER_DATE)]),
    ];
    assert_eq!(
        delete_conflict(|_| {}, &commits),
        conflict(8, Some("WRITE"), Occ(OccCheck::ReadAppend))
    );
}

#[test]
fn earliest_read_append_version_is_reported() {
    // Versions compare as numbers, so 9 comes before 10.
    let commits = [
        (9, vec![commit_info("WRITE"), add("f9", DELETED_DATE)]),
        (10, vec![commit_info("WRITE"), add("f10", DELETED_DATE)]),
    ];
    let result = delete_conflict(|facts| facts.snapshot_version = 8, &commits);
    let expected = conflict(9, Some("WRITE"), Occ(OccCheck::ReadAppend));
    assert_eq!(result, expected);
}

#[rstest]
#[case::read_delete(&[], &[DELETED_FILE], OccCheck::ReadDelete)]
#[case::delete_delete(&[DELETED_FILE], &[], OccCheck::DeleteDelete)]
fn winner_remove_conflicts_whatever_its_data_change(
    #[case] removed: &[&str],
    #[case] read: &[&str],
    #[case] check: OccCheck,
    #[values(true, false)] data_change: bool,
) {
    let actions = vec![commit_info("OPTIMIZE"), remove(DELETED_FILE, data_change)];
    let result = detect_with(|_| {}, &[(7, actions)], removed, read).unwrap();
    assert_eq!(result, conflict(7, Some("OPTIMIZE"), Occ(check)));
}

#[test]
fn files_scope_passes_remove_of_unread_file() {
    let actions = vec![
        commit_info("WRITE"),
        remove("date=2026-10-02/part-b.parquet", true),
    ];
    assert_eq!(delete_conflict(|_| {}, &[(7, actions)]), None);
}

#[rstest]
#[case::read_append_before_other_checks_of_one_version(
    READ_VERSION,
    vec![(7, vec![commit_info("WRITE"), remove(DELETED_FILE, true), add("f7", DELETED_DATE)])],
    write_at_7(OccCheck::ReadAppend),
)]
// An earlier `ReadDelete` comes before a later `ReadAppend`.
#[case::earlier_version_then_check_order(
    8,
    vec![
        (9, vec![commit_info("DELETE"), remove(DELETED_FILE, true)]),
        (10, vec![commit_info("WRITE"), add("f10", DELETED_DATE)]),
    ],
    conflict(9, Some("DELETE"), Occ(OccCheck::ReadDelete)),
)]
fn occ_reporting_order(
    #[case] checked_version: Version,
    #[case] commits: Vec<(Version, Vec<Value>)>,
    #[case] expected: Option<Conflict>,
) {
    let result = delete_conflict(|facts| facts.snapshot_version = checked_version, &commits);
    assert_eq!(result, expected);
}

// === Read scope ===

#[rstest]
#[case::whole_table_conflicts_with_add_in_other_partition(
    true,
    &[DELETED_FILE],
    add("f7", OTHER_DATE),
    write_at_7(OccCheck::ReadAppend),
)]
#[case::whole_table_conflicts_with_remove_of_unread_file(
    true,
    &[DELETED_FILE],
    remove("date=2026-10-02/part-b.parquet", true),
    write_at_7(OccCheck::ReadDelete),
)]
#[case::whole_table_passes_winner_without_file_actions(
    true,
    &[DELETED_FILE],
    txn("other-app"),
    None,
)]
#[case::nothing_passes_add_in_read_partition(
    false,
    &[],
    add("f7", DELETED_DATE),
    None,
)]
#[case::nothing_passes_remove_of_unremoved_file(
    false,
    &[],
    remove(DELETED_FILE, true),
    None,
)]
fn whole_table_or_nothing_read_scope(
    #[case] whole_table: bool,
    #[case] removed: &[&str],
    #[case] action: Value,
    #[case] expected: Option<Conflict>,
) {
    let set_scope = |facts: &mut TxnFacts| {
        facts.reads_whole_table = whole_table;
        facts.has_read_files = false;
        facts.read_predicate = None;
        facts.rewrites_files = !removed.is_empty();
    };
    let commits = [(7, vec![commit_info("WRITE"), action])];
    assert_eq!(
        detect_with(set_scope, &commits, removed, &[]).unwrap(),
        expected
    );
}

/// Clears the two data-change facts, as an OPTIMIZE has them.
fn make_optimize_facts(facts: &mut LoserFacts) {
    facts.has_data_change = false;
    facts.operation_changes_data = false;
}

#[rstest]
#[case::write_serializable_skips_blind_append_winner(|_: &mut LoserFacts| {}, vec![7, 9])]
#[case::write_serializable_metadata_change_checks_blind_append(
    |facts: &mut LoserFacts| facts.changes_metadata = true,
    vec![7, 8, 9],
)]
#[case::serializable_checks_blind_append(
    |facts: &mut LoserFacts| facts.isolation_level = IsolationLevel::Serializable,
    vec![7, 8, 9],
)]
#[case::loser_that_read_nothing_skips_all(
    |facts: &mut LoserFacts| {
        facts.read_scope = ReadScope::Nothing;
        facts.rewrites_files = false;
    },
    vec![],
)]
#[case::optimize_drops_to_snapshot_isolation(make_optimize_facts, vec![])]
#[case::optimize_with_metadata_change_keeps_write_serializable(
    |facts: &mut LoserFacts| { make_optimize_facts(facts); facts.changes_metadata = true; },
    vec![7, 8, 9],
)]
#[case::optimize_with_other_domain_keeps_write_serializable(
    |facts: &mut LoserFacts| {
        make_optimize_facts(facts);
        facts.written_domains = vec!["app.x".into()];
    },
    vec![7, 9],
)]
#[case::optimize_with_only_row_tracking_domain_drops_to_snapshot_isolation(
    |facts: &mut LoserFacts| {
        make_optimize_facts(facts);
        facts.written_domains = vec![ROW_TRACKING_DOMAIN_NAME.into()];
    },
    vec![],
)]
#[case::other_actions_keep_isolation(
    |facts: &mut LoserFacts| { make_optimize_facts(facts); facts.has_other_actions = true; },
    vec![7, 9],
)]
#[case::write_serializable_data_changing_operation_keeps_isolation(
    |facts: &mut LoserFacts| facts.has_data_change = false,
    vec![7, 9],
)]
#[case::write_serializable_data_change_keeps_isolation_for_operation_without_data_change(
    |facts: &mut LoserFacts| facts.operation_changes_data = false,
    vec![7, 9],
)]
#[case::serializable_without_data_change_drops_isolation(
    |facts: &mut LoserFacts| {
        facts.isolation_level = IsolationLevel::Serializable;
        facts.has_data_change = false;
    },
    vec![],
)]
#[case::snapshot_isolation_without_data_change_checks_nothing(
    |facts: &mut LoserFacts| {
        facts.isolation_level = IsolationLevel::SnapshotIsolation;
        facts.has_data_change = false;
    },
    vec![],
)]
fn read_append_versions(#[case] adjust: fn(&mut LoserFacts), #[case] expected: Vec<Version>) {
    // These cases set the T facts that `TxnFacts` can't hold apart, such as an operation that
    // changes data with `dataChange` unset, so they start from `LoserFacts`.
    let mut facts = LoserFacts::new(&deleted_date_txn(READ_VERSION), ReadScope::WholeTable);
    adjust(&mut facts);
    // No case expects version 10 or 11: `read_append` never checks a row-tracking backfill or
    // unbackfill.
    let winners = [
        fake_winner_facts(7, "WRITE", false),
        fake_winner_facts(8, "WRITE", true),
        fake_winner_facts(9, "MERGE", false),
        fake_winner_facts(10, ROW_TRACKING_BACKFILL_OPERATION, false),
        fake_winner_facts(11, ROW_TRACKING_UNBACKFILL_OPERATION, false),
    ];
    assert_eq!(select_read_append_versions(&facts, &winners), expected);
}

// === Partition values ===

/// The first file-level violation of the default T with the partition read `schema` through
/// `predicate`, against `winner_add`.
fn partition_conflict(
    schema: SchemaRef,
    predicate: Option<PredicateRef>,
    winner_add: Value,
) -> Option<Conflict> {
    let commits = [(7, vec![commit_info("WRITE"), winner_add])];
    detect_with(
        |facts| {
            facts.logical_partition_schema = schema;
            facts.read_predicate = predicate;
        },
        &commits,
        &[DELETED_FILE],
        &[DELETED_FILE],
    )
    .unwrap()
}

fn deleted_date() -> Option<PredicateRef> {
    Some(equals("date", date(DELETED_DATE)))
}

/// An add of `f7` whose `partitionValues` JSON is `values`. `Add` can't hold a null value.
fn add_with_partition_values(values: Value) -> Value {
    let mut winner_add = add("f7", DELETED_DATE);
    winner_add["add"]["partitionValues"] = values;
    winner_add
}

fn null_date() -> Value {
    add_with_partition_values(json!({"date": null}))
}

#[rstest]
#[case::predicate_matches_read_partition(
    deleted_date(),
    add("f7", DELETED_DATE),
    write_at_7(OccCheck::ReadAppend)
)]
#[case::predicate_skips_other_partition(
    deleted_date(),
    add("f7", OTHER_DATE),
    write_at_7(OccCheck::ReadAppend)
)]
#[case::none_matches_every_partition(None, add("f7", OTHER_DATE), write_at_7(OccCheck::ReadAppend))]
#[case::equality_predicate_skips_null_value(
    deleted_date(),
    null_date(),
    write_at_7(OccCheck::ReadAppend)
)]
fn partition_predicate_selects_adds(
    #[case] predicate: Option<PredicateRef>,
    #[case] winner_add: Value,
    #[case] expected: Option<Conflict>,
) {
    let schema = schema_ref! { nullable "date": DATE };
    assert_eq!(partition_conflict(schema, predicate, winner_add), expected);
}

#[rstest]
#[case::both_values_match(DELETED_DATE, "us", write_at_7(OccCheck::ReadAppend))]
#[case::other_region_passes(DELETED_DATE, "eu", write_at_7(OccCheck::ReadAppend))]
#[case::other_date_passes(OTHER_DATE, "us", write_at_7(OccCheck::ReadAppend))]
fn two_partition_columns_must_both_match(
    #[case] winner_date: &str,
    #[case] winner_region: &str,
    #[case] expected: Option<Conflict>,
) {
    let schema = schema_ref! { nullable "date": DATE, nullable "region": STRING };
    let predicate = Predicate::and(
        col!("date").eq(lit(date(DELETED_DATE))),
        col!("region").eq(lit("us")),
    );
    let predicate = Some(Arc::new(predicate));
    let winner_add =
        add_with_partition_values(json!({"date": winner_date, "region": winner_region}));
    assert_eq!(partition_conflict(schema, predicate, winner_add), expected);
}

#[rstest]
#[case::not_null_partition_field_reads_null_value_as_null(
    schema_ref! { not_null "date": DATE },
    Some(Arc::new(col!("date").is_null())),
    null_date()
)]
#[case::unpartitioned_table_ignores_false_predicate(
    schema_ref! {},
    Some(Arc::new(Predicate::FALSE)),
    add_with_partition_values(json!({}))
)]
fn partition_schema_selects_adds(
    #[case] schema: SchemaRef,
    #[case] predicate: Option<PredicateRef>,
    #[case] winner_add: Value,
) {
    assert_eq!(
        partition_conflict(schema, predicate, winner_add),
        write_at_7(OccCheck::ReadAppend)
    );
}
