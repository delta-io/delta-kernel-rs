use std::sync::Arc;

use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::expressions::{MapToStructOptions, Predicate, PredicateRef, Scalar};
use delta_kernel::schema::schema_ref;
use delta_kernel::transaction::UpdateTableOperation;
use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

use super::*;
use crate::occ::Reads;
use crate::occ::relations::run_versions;
use crate::occ::test_support::{
    WinnerTable, add, add_with_partition_values, commit_info, date_is, files_scope, remove, txn,
    with_added, with_dv_updated, with_removed,
};

const DELETED_DATE: &str = "2026-10-01";
const OTHER_DATE: &str = "2026-10-02";
const DELETED_FILE: &str = "date=2026-10-01/part-a.parquet";

/// A `commitInfo` with `operation` and `isBlindAppend`.
fn info(operation: &str, is_blind_append: bool) -> Value {
    json!({"commitInfo": {
        "timestamp": 0,
        "operation": operation,
        "isBlindAppend": is_blind_append,
    }})
}

fn add_without_data_change(path: &str, date: &str) -> Value {
    let mut action = add(path, date);
    action["add"]["dataChange"] = json!(false);
    action
}

/// An `add` with no `partitionValues`, so its partition is NULL.
fn add_without_partition_values(path: &str) -> Value {
    json!({"add": {
        "path": path,
        "size": 1,
        "modificationTime": 0,
        "dataChange": true,
    }})
}

fn identity(txn: TxnInputs) -> TxnInputs {
    txn
}

/// The winners of the read-append selection tests. Version 4 is a backfill and version 5 an
/// unbackfill, which the check never selects.
fn candidates() -> Vec<(Version, Vec<Value>)> {
    vec![
        (1, vec![info("WRITE", false)]),
        (2, vec![info("WRITE", true)]),
        (3, vec![info("MERGE", false)]),
        (4, vec![info("ROW TRACKING BACKFILL", false)]),
        (5, vec![info("ROW TRACKING UNBACKFILL", false)]),
    ]
}

/// The read-append versions that T selects over `candidates`, on a table with `isolation`. T
/// changes no metadata or protocol unless `configure` says so.
fn selected(
    isolation: Option<&str>,
    operation: UpdateTableOperation,
    configure: fn(TxnInputs) -> TxnInputs,
) -> Vec<Version> {
    let table = match isolation {
        Some(level) => WinnerTable::with_isolation_level(level, &candidates()),
        None => WinnerTable::new(&candidates()),
    };
    let facts = table.facts();
    let base = TxnInputs::new(table.read(), operation)
        .unwrap()
        .with_changed_metadata(false)
        .with_protocol_change(false);
    let txn = configure(base);
    select_read_append_versions(&txn, &facts)
}

#[rstest]
#[case::write_serializable_skips_blind_append_winner(
    Some("WriteSerializable"), UpdateTableOperation::Delete, identity, vec![1, 3],
)]
#[case::write_serializable_metadata_change_checks_blind_append(
    Some("WriteSerializable"),
    UpdateTableOperation::Delete,
    |t: TxnInputs| t.with_changed_metadata(true),
    vec![1, 2, 3],
)]
#[case::serializable_checks_blind_append(
    None, UpdateTableOperation::Delete, identity, vec![1, 2, 3],
)]
#[case::optimize_drops_to_snapshot_isolation(
    Some("WriteSerializable"),
    UpdateTableOperation::Optimize,
    |t: TxnInputs| t.with_data_change(false),
    vec![],
)]
#[case::optimize_with_metadata_change_keeps_write_serializable(
    Some("WriteSerializable"),
    UpdateTableOperation::Optimize,
    |t: TxnInputs| t.with_data_change(false).with_changed_metadata(true),
    vec![1, 2, 3],
)]
#[case::optimize_with_other_domain_keeps_write_serializable(
    Some("WriteSerializable"),
    UpdateTableOperation::Optimize,
    |t: TxnInputs| t.with_data_change(false).with_written_domains(["app.x"]),
    vec![1, 3],
)]
#[case::optimize_with_only_row_tracking_domain_drops_to_snapshot_isolation(
    Some("WriteSerializable"),
    UpdateTableOperation::Optimize,
    |t: TxnInputs| t.with_data_change(false).with_written_domains(["delta.rowTracking"]),
    vec![],
)]
#[case::optimize_with_protocol_change_keeps_write_serializable(
    Some("WriteSerializable"),
    UpdateTableOperation::Optimize,
    |t: TxnInputs| t.with_data_change(false).with_protocol_change(true),
    vec![1, 3],
)]
#[case::other_actions_keep_isolation(
    Some("WriteSerializable"),
    UpdateTableOperation::Optimize,
    |t: TxnInputs| t.with_data_change(false).with_written_app_ids(["app-a"]),
    vec![1, 3],
)]
#[case::write_serializable_data_changing_operation_keeps_isolation(
    Some("WriteSerializable"),
    UpdateTableOperation::Delete,
    |t: TxnInputs| t.with_data_change(false),
    vec![1, 3],
)]
#[case::write_serializable_operation_without_data_change_keeps_isolation(
    Some("WriteSerializable"), UpdateTableOperation::Optimize, identity, vec![1, 3],
)]
#[case::serializable_without_data_change_drops_isolation(
    None,
    UpdateTableOperation::Delete,
    |t: TxnInputs| t.with_data_change(false),
    vec![],
)]
#[case::read_nothing_selects_no_version(
    Some("WriteSerializable"),
    UpdateTableOperation::Delete,
    |t: TxnInputs| t.with_reads(Reads::new(ReadScope::Nothing)),
    vec![],
)]
fn read_append_versions_are_selected(
    #[case] isolation: Option<&str>,
    #[case] operation: UpdateTableOperation,
    #[case] configure: fn(TxnInputs) -> TxnInputs,
    #[case] expected: Vec<Version>,
) {
    assert_eq!(selected(isolation, operation, configure), expected);
}

/// The versions that the read-append check fails for a DELETE on a WriteSerializable table that
/// `configure` sets up, over the winners of `commits`.
fn read_append_on(
    commits: &[(Version, Vec<Value>)],
    configure: impl FnOnce(TxnInputs) -> TxnInputs,
    partitioned: bool,
) -> Vec<Version> {
    let table = WinnerTable::with_isolation_level("WriteSerializable", commits);
    let facts = table.facts();
    let txn = configure(TxnInputs::new(table.read(), UpdateTableOperation::Delete).unwrap());
    let files = table
        .view()
        .winner_file_changes(&MapToStructOptions::default())
        .unwrap();
    let executor = SyncPlanExecutor::default();
    match read_append_versions(files, &facts, &txn, partitioned).unwrap() {
        Some(versions) => run_versions(&executor, versions).unwrap(),
        None => Vec::new(),
    }
}

#[rstest]
#[case::add_without_data_change_in_read_partition_fails(
    vec![info("WRITE", false), add_without_data_change("f7", DELETED_DATE)],
    vec![1],
)]
#[case::add_without_commit_info_fails_read_append(vec![add("f7", DELETED_DATE)], vec![1])]
fn whole_table_add_in_read_partition_fails_read_append(
    #[case] actions: Vec<Value>,
    #[case] expected: Vec<Version>,
) {
    assert_eq!(read_append_on(&[(1, actions)], identity, true), expected);
}

#[test]
fn read_append_reports_every_violating_version() {
    let commits = [
        (1, vec![info("WRITE", false), add("f1", DELETED_DATE)]),
        (2, vec![info("WRITE", false), add("f2", DELETED_DATE)]),
    ];
    assert_eq!(read_append_on(&commits, identity, true), vec![1, 2]);
}

#[rstest]
#[case::eligible_winner_in_another_partition(OTHER_DATE, vec![])]
#[case::eligible_winner_in_the_read_partition(DELETED_DATE, vec![2])]
fn read_append_checks_eligible_winners_in_a_mixed_range(
    #[case] eligible_partition: &str,
    #[case] expected: Vec<Version>,
) {
    let commits = [
        (1, vec![info("WRITE", true), add("blind", DELETED_DATE)]),
        (
            2,
            vec![info("WRITE", false), add("checked", eligible_partition)],
        ),
    ];
    let configure = |txn: TxnInputs| {
        let root = Url::parse("memory:///").unwrap();
        let scope = files_scope(&root, &[], Some(date_is(DELETED_DATE)));
        txn.with_changed_metadata(false)
            .with_reads(Reads::new(scope))
    };

    let actual = read_append_on(&commits, configure, true);

    assert_eq!(actual, expected);
}

#[rstest]
#[case::whole_table_conflicts_with_add_in_other_partition(
    add("f7", OTHER_DATE), vec![1],
)]
#[case::whole_table_passes_winner_without_file_actions(txn("other-app"), vec![])]
fn whole_table_read_append_by_winner_action(
    #[case] winner_action: Value,
    #[case] expected: Vec<Version>,
) {
    let commits = [(1, vec![info("WRITE", false), winner_action])];
    assert_eq!(read_append_on(&commits, identity, true), expected);
}

#[test]
fn nothing_scope_passes_add_in_read_partition() {
    let commits = [(1, vec![info("WRITE", false), add("f7", DELETED_DATE)])];
    let configure = |txn: TxnInputs| txn.with_reads(Reads::new(ReadScope::Nothing));
    assert_eq!(
        read_append_on(&commits, configure, true),
        Vec::<Version>::new()
    );
}

#[rstest]
#[case::predicate_matches_read_partition(
    Some(date_is(DELETED_DATE)), add("f7", DELETED_DATE), vec![1],
)]
#[case::predicate_skips_other_partition(Some(date_is(DELETED_DATE)), add("f7", OTHER_DATE), vec![])]
#[case::none_matches_every_partition(None, add("f7", OTHER_DATE), vec![1])]
#[case::equality_predicate_skips_null_value(
    Some(date_is(DELETED_DATE)),
    add_with_partition_values("f7", json!({"date": null})),
    vec![],
)]
#[case::add_without_partition_values_matches_the_predicate(
    Some(date_is(DELETED_DATE)), add_without_partition_values("no-values.parquet"), vec![1],
)]
fn partition_predicate_selects_read_append_adds(
    #[case] predicate: Option<PredicateRef>,
    #[case] winner_add: Value,
    #[case] expected: Vec<Version>,
) {
    let commits = [(1, vec![info("WRITE", false), winner_add])];
    let configure = move |txn: TxnInputs| {
        let scope = files_scope(&Url::parse("memory:///").unwrap(), &[], predicate);
        txn.with_reads(Reads::new(scope))
    };
    assert_eq!(read_append_on(&commits, configure, true), expected);
}

#[test]
fn unpartitioned_table_ignores_the_partition_predicate() {
    let commits = [(1, vec![info("WRITE", false), add("f7", OTHER_DATE)])];
    let predicate = Arc::new(Predicate::FALSE);
    let configure = move |txn: TxnInputs| {
        let scope = files_scope(&Url::parse("memory:///").unwrap(), &[], Some(predicate));
        txn.with_reads(Reads::new(scope))
    };
    assert_eq!(read_append_on(&commits, configure, false), vec![1]);
}

// === Read-delete and delete-delete ===

/// The read-delete and delete-delete versions of the winners of `commits` for a DELETE on a
/// WriteSerializable table that `configure` sets up.
fn delete_checks_on(
    commits: &[(Version, Vec<Value>)],
    configure: impl FnOnce(TxnInputs) -> TxnInputs,
) -> (Vec<Version>, Vec<Version>) {
    let table = WinnerTable::with_isolation_level("WriteSerializable", commits);
    let txn = configure(TxnInputs::new(table.read(), UpdateTableOperation::Delete).unwrap());
    let winner_files = || {
        table
            .view()
            .winner_file_changes(&MapToStructOptions::default())
            .unwrap()
    };
    let executor = SyncPlanExecutor::default();
    let read_delete = match read_delete_versions(winner_files(), &txn).unwrap() {
        Some(versions) => run_versions(&executor, versions).unwrap(),
        None => Vec::new(),
    };
    let delete_delete = run_versions(
        &executor,
        delete_delete_versions(winner_files(), &txn).unwrap(),
    )
    .unwrap();
    (read_delete, delete_delete)
}

#[rstest]
#[case::data_changing_remove(true)]
#[case::remove_without_data_change(false)]
fn winner_remove_of_a_read_file_fails_read_delete(#[case] data_change: bool) {
    let commits = [(
        1,
        vec![info("WRITE", false), remove(DELETED_FILE, data_change)],
    )];
    let configure = |txn: TxnInputs| {
        let scope = files_scope(&Url::parse("memory:///").unwrap(), &[DELETED_FILE], None);
        txn.with_reads(Reads::new(scope))
    };
    let (read_delete, _) = delete_checks_on(&commits, configure);
    assert_eq!(read_delete, vec![1]);
}

#[rstest]
#[case::t_removes_the_file(|txn: TxnInputs| with_removed(txn, &[DELETED_FILE]))]
#[case::t_updates_its_deletion_vector(|txn: TxnInputs| with_dv_updated(txn, &[DELETED_FILE]))]
#[case::t_adds_the_file_again(|txn: TxnInputs| with_added(txn, &[DELETED_FILE]))]
fn winner_remove_of_a_file_t_stages_fails_delete_delete(
    #[case] configure: fn(TxnInputs) -> TxnInputs,
) {
    let commits = [(1, vec![info("WRITE", false), remove(DELETED_FILE, true)])];
    let (_, delete_delete) = delete_checks_on(&commits, configure);
    assert_eq!(delete_delete, vec![1]);
}

#[test]
fn files_scope_passes_remove_of_unread_file() {
    let commits = [(
        1,
        vec![
            info("WRITE", false),
            remove("date=2026-10-02/part-b.parquet", true),
        ],
    )];
    let configure = |txn: TxnInputs| {
        let scope = files_scope(&Url::parse("memory:///").unwrap(), &[DELETED_FILE], None);
        txn.with_reads(Reads::new(scope))
    };
    assert_eq!(delete_checks_on(&commits, configure), (vec![], vec![]));
}

#[test]
fn whole_table_read_conflicts_with_remove_of_unread_file() {
    let commits = [(
        1,
        vec![
            info("WRITE", false),
            remove("date=2026-10-02/part-b.parquet", true),
        ],
    )];
    let (read_delete, delete_delete) = delete_checks_on(&commits, identity);
    assert_eq!((read_delete, delete_delete), (vec![1], vec![]));
}

#[test]
fn nothing_scope_passes_remove_of_unstaged_file() {
    let commits = [(1, vec![info("WRITE", false), remove(DELETED_FILE, true)])];
    let configure = |txn: TxnInputs| txn.with_reads(Reads::new(ReadScope::Nothing));
    assert_eq!(delete_checks_on(&commits, configure), (vec![], vec![]));
}

#[rstest]
#[case::earliest_version(
    vec![
        (1, vec![info("DELETE", false), remove(DELETED_FILE, true)]),
        (2, vec![info("WRITE", false), add("later.parquet", DELETED_DATE)]),
    ],
    ReadScope::WholeTable,
    false,
    Some((1, FileCheck::ReadDelete)),
)]
#[case::same_version_priority(
    vec![(1, vec![
        info("WRITE", false),
        add("new.parquet", DELETED_DATE),
        remove(DELETED_FILE, true),
    ])],
    ReadScope::WholeTable,
    true,
    Some((1, FileCheck::ReadAppend)),
)]
#[case::read_delete_before_delete_delete(
    vec![(1, vec![info("DELETE", false), remove(DELETED_FILE, true)])],
    ReadScope::WholeTable,
    true,
    Some((1, FileCheck::ReadDelete)),
)]
#[case::delete_delete_only(
    vec![(1, vec![info("DELETE", false), remove(DELETED_FILE, true)])],
    ReadScope::Nothing,
    true,
    Some((1, FileCheck::DeleteDelete)),
)]
fn file_checks_return_earliest_violation(
    #[case] commits: Vec<(Version, Vec<Value>)>,
    #[case] scope: ReadScope,
    #[case] stage_add: bool,
    #[case] expected: Option<(Version, FileCheck)>,
) {
    let table = WinnerTable::with_isolation_level("Serializable", &commits);
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::Delete)
        .unwrap()
        .with_reads(Reads::new(scope));
    let txn = if stage_add {
        with_added(txn, &[DELETED_FILE])
    } else {
        txn
    };
    let facts = table.facts();
    let files = table
        .view()
        .winner_file_changes(&MapToStructOptions::default())
        .unwrap();
    let actual =
        file_check_violation(&SyncPlanExecutor::default(), files, &facts, &txn, true).unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn file_checks_order_versions_near_i64_max() {
    let table = WinnerTable::new(&[
        (1, vec![info("WRITE", false)]),
        (2, vec![info("WRITE", false)]),
    ]);
    let mut facts = table.facts();
    facts[0].version = (i64::MAX - 1) as Version;
    facts[1].version = i64::MAX as Version;
    let schema = schema_ref! {
        not_null "version": LONG,
        not_null "kind": STRING,
        not_null "path": STRING
    };
    let rows = vec![
        vec![
            Scalar::from(i64::MAX),
            Scalar::from("add"),
            Scalar::from("later"),
        ],
        vec![
            Scalar::from(i64::MAX - 1),
            Scalar::from("remove"),
            Scalar::from(DELETED_FILE),
        ],
        vec![
            Scalar::from(i64::MAX - 1),
            Scalar::from("add"),
            Scalar::from("earlier"),
        ],
    ];
    let files = PlanBuilder::values(schema, rows).unwrap();
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::Delete).unwrap();

    let actual =
        file_check_violation(&SyncPlanExecutor::default(), files, &facts, &txn, false).unwrap();

    let expected = Some(((i64::MAX - 1) as Version, FileCheck::ReadAppend));
    assert_eq!(actual, expected);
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
    let table = WinnerTable::new(&[(1, vec![commit_info("WRITE")])]);
    let txn = TxnInputs::new(table.read(), operation).unwrap();
    assert_eq!(txn.operation_changes_data(), expected);
}
