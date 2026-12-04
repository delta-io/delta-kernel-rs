use delta_kernel::expressions::{Predicate, col, lit};
use delta_kernel::plans::PlanExecutor as _;
use rstest::rstest;

use super::*;
use crate::occ::ConflictKind::Occ;
use crate::occ::occ_plan::{first_occ_conflict, occ_plan, select_read_append_versions};
use crate::occ::winner_check_plan::{
    ROW_TRACKING_BACKFILL_OPERATION, ROW_TRACKING_UNBACKFILL_OPERATION,
};

#[test]
fn all_lists_each_check_at_its_priority() {
    for (index, check) in OccCheck::ALL.into_iter().enumerate() {
        assert_eq!(check.priority(), index);
    }
}

/// The first OCC violation of the default T after `adjust`, where T removes the files in
/// `removed` and reads the files in `read`.
fn occ_conflict(
    read_version: Version,
    read_scope: &ReadScope,
    adjust: impl FnOnce(&mut LoserFacts),
    removed: &[&str],
    read: &[&str],
    commits: &[(Version, Vec<Value>)],
) -> Option<Conflict> {
    let mut facts = partitioned_delete_facts(read_scope);
    adjust(&mut facts);
    let removed = Vec::from_iter(removed.iter().map(|path| path.to_string()));
    let read = Vec::from_iter(read.iter().map(|path| path.to_string()));
    let (_table, winners) = table_winners(read_version, commits);
    let summaries = winner_summaries(&facts, &winners);
    let versions = select_read_append_versions(&facts, &summaries);
    let relations = LoserRelations::from_paths(&removed, vec![], Some(&read));
    let plan = occ_plan(&facts, &winners, &versions, relations).unwrap();
    let result = SyncPlanExecutor::default().execute_op(Operation::QueryPlan(plan));
    first_occ_conflict(result.unwrap(), &summaries).unwrap()
}

/// The first OCC violation of the default T, which reads and removes `DELETED_FILE`, with the
/// read scope `read_scope`.
fn delete_conflict_in(
    read_scope: &ReadScope,
    adjust: impl FnOnce(&mut LoserFacts),
    commits: &[(Version, Vec<Value>)],
) -> Option<Conflict> {
    occ_conflict(
        READ_VERSION,
        read_scope,
        adjust,
        &[DELETED_FILE],
        &[DELETED_FILE],
        commits,
    )
}

/// The first OCC violation of the default T, which reads and removes `DELETED_FILE`.
fn delete_conflict(
    adjust: impl FnOnce(&mut LoserFacts),
    commits: &[(Version, Vec<Value>)],
) -> Option<Conflict> {
    delete_conflict_in(&deleted_date_scope(&[DELETED_FILE]), adjust, commits)
}

/// Like `delete_conflict`, for a loser that read at `read_version`.
fn delete_conflict_at(
    read_version: Version,
    adjust: impl FnOnce(&mut LoserFacts),
    commits: &[(Version, Vec<Value>)],
) -> Option<Conflict> {
    occ_conflict(
        read_version,
        &deleted_date_scope(&[DELETED_FILE]),
        adjust,
        &[DELETED_FILE],
        &[DELETED_FILE],
        commits,
    )
}

fn write_at_7(check: OccCheck) -> Option<Conflict> {
    conflict(7, Some("WRITE"), Occ(check))
}

/// An add of `path` in partition `date` that T's commit wrote without `dataChange`.
fn add_without_data_change(path: &str, date: &str) -> Value {
    let mut action = add(path, date);
    action["add"]["dataChange"] = json!(false);
    action
}

// === File checks ===

#[rstest]
#[case::add_without_data_change_in_deleted_partition_fails(
    vec![commit_info("WRITE"), add_without_data_change("f7", DELETED_DATE)],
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
fn earliest_read_append_version_is_reported() {
    // Versions compare as numbers, so 9 comes before 10.
    let commits = [
        (9, vec![commit_info("WRITE"), add("f9", DELETED_DATE)]),
        (10, vec![commit_info("WRITE"), add("f10", DELETED_DATE)]),
    ];
    let result = delete_conflict_at(8, |_| {}, &commits);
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
    let scope = deleted_date_scope(read);
    let result = occ_conflict(READ_VERSION, &scope, |_| {}, removed, read, &[(7, actions)]);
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
    let result = delete_conflict_at(checked_version, |_| {}, &commits);
    assert_eq!(result, expected);
}

// === Read scope ===

#[rstest]
#[case::whole_table_conflicts_with_add_in_other_partition(
    ReadScope::WholeTable,
    &[DELETED_FILE],
    add("f7", OTHER_DATE),
    write_at_7(OccCheck::ReadAppend),
)]
#[case::whole_table_conflicts_with_remove_of_unread_file(
    ReadScope::WholeTable,
    &[DELETED_FILE],
    remove("date=2026-10-02/part-b.parquet", true),
    write_at_7(OccCheck::ReadDelete),
)]
#[case::whole_table_passes_winner_without_file_actions(
    ReadScope::WholeTable,
    &[DELETED_FILE],
    txn("other-app"),
    None,
)]
#[case::nothing_passes_add_in_read_partition(
    ReadScope::Nothing,
    &[],
    add("f7", DELETED_DATE),
    None,
)]
#[case::nothing_passes_remove_of_unremoved_file(
    ReadScope::Nothing,
    &[],
    remove(DELETED_FILE, true),
    None,
)]
fn whole_table_or_nothing_read_scope(
    #[case] read_scope: ReadScope,
    #[case] removed: &[&str],
    #[case] action: Value,
    #[case] expected: Option<Conflict>,
) {
    let set_rewrites = |facts: &mut LoserFacts| facts.rewrites_files = !removed.is_empty();
    let commits = [(7, vec![commit_info("WRITE"), action])];
    assert_eq!(
        occ_conflict(
            READ_VERSION,
            &read_scope,
            set_rewrites,
            removed,
            &[],
            &commits
        ),
        expected
    );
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
#[case::optimize_drops_to_snapshot_isolation(make_optimize, vec![])]
#[case::optimize_with_metadata_change_keeps_write_serializable(
    |facts: &mut LoserFacts| { make_optimize(facts); facts.changes_metadata = true; },
    vec![7, 8, 9],
)]
#[case::optimize_with_other_domain_keeps_write_serializable(
    |facts: &mut LoserFacts| {
        make_optimize(facts);
        facts.written_domains = vec!["app.x".into()];
    },
    vec![7, 9],
)]
#[case::optimize_with_only_row_tracking_domain_drops_to_snapshot_isolation(
    |facts: &mut LoserFacts| {
        make_optimize(facts);
        facts.written_domains = vec![ROW_TRACKING_DOMAIN_NAME.into()];
    },
    vec![],
)]
#[case::other_actions_keep_isolation(
    |facts: &mut LoserFacts| { make_optimize(facts); facts.has_other_actions = true; },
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
    let scope = deleted_date_scope(&[]);
    let mut facts = partitioned_delete_facts(&scope);
    adjust(&mut facts);
    assert_eq!(
        select_read_append_versions(&facts, &read_append_candidates()),
        expected
    );
}

/// The winners of the read-append version selection tests. No test expects version 10 or 11:
/// `read_append` never checks a row-tracking backfill or unbackfill.
fn read_append_candidates() -> Vec<WinnerSummary> {
    vec![
        fake_summary(7, "WRITE", false),
        fake_summary(8, "WRITE", true),
        fake_summary(9, "MERGE", false),
        fake_summary(10, ROW_TRACKING_BACKFILL_OPERATION, false),
        fake_summary(11, ROW_TRACKING_UNBACKFILL_OPERATION, false),
    ]
}

#[test]
fn loser_that_read_nothing_selects_no_read_append_version() {
    let scope = ReadScope::Nothing;
    let mut facts = partitioned_delete_facts(&scope);
    facts.rewrites_files = false;
    assert_eq!(
        select_read_append_versions(&facts, &read_append_candidates()),
        Vec::<Version>::new()
    );
}

// === Partition values ===

/// The first OCC violation of the default T with the given partition read, against `winner_add`.
fn partition_conflict(
    schema: SchemaRef,
    predicate: Option<PredicateRef>,
    winner_add: Value,
) -> Option<Conflict> {
    let scope = files_scope(vec![DELETED_FILE.to_string()], schema, predicate);
    let commits = [(7, vec![commit_info("WRITE"), winner_add])];
    delete_conflict_in(&scope, |_| {}, &commits)
}

fn deleted_date() -> Option<PredicateRef> {
    Some(equals("date", date(DELETED_DATE)))
}

fn null_date() -> Value {
    add_with_partition_values("f7", json!({"date": null}))
}

#[rstest]
#[case::predicate_matches_read_partition(
    deleted_date(),
    add("f7", DELETED_DATE),
    write_at_7(OccCheck::ReadAppend)
)]
#[case::predicate_skips_other_partition(deleted_date(), add("f7", OTHER_DATE), None)]
#[case::none_matches_every_partition(None, add("f7", OTHER_DATE), write_at_7(OccCheck::ReadAppend))]
#[case::equality_predicate_skips_null_value(deleted_date(), null_date(), None)]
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
#[case::other_region_passes(DELETED_DATE, "eu", None)]
#[case::other_date_passes(OTHER_DATE, "us", None)]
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
        add_with_partition_values("f7", json!({"date": winner_date, "region": winner_region}));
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
    add_with_partition_values("f7", json!({}))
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
