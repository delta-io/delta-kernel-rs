use std::sync::Arc;

use delta_kernel::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::expressions::{Expression, PredicateRef, Scalar, lit};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::plans::{Operation, PlanBuilder, PlanResult};
use delta_kernel::scan::state::ScanFile as ScanStateFile;
use delta_kernel::schema::{DataType, StructField, StructType, schema_ref};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::transaction::winner_file_columns::column::KIND;
use delta_kernel::transaction::{ConflictView, Transaction, UpdateTableOperation};
use delta_kernel::{
    Engine, FilteredEngineData, KernelResult, KernelResultIterator, Snapshot, SnapshotRef, Version,
};
use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_utils::{add_commit, read_actions_from_commit};
use url::Url;

use super::winner_rules::ROW_TRACKING_DOMAIN;
use super::*;
use crate::occ::test_support::{
    WinnerTable, add, commit_info, copy_table, date, date_is, domain, files_scope,
    manifest_checkpoint, metadata, partitioned_add_batch, protocol, read_files_of, remove,
    removed_domain, test_engine, txn, with_added, with_removed,
};

mod end_to_end;
mod real_table;

const DELETED_DATE: &str = "2026-10-01";
const OTHER_DATE: &str = "2026-10-02";
const DELETED_FILE: &str = "date=2026-10-01/part-a.parquet";

/// A winner that removes its `path` with no `path`, so the view reports a NULL path.
fn remove_without_path() -> Value {
    json!({"remove": {"deletionTimestamp": 0, "dataChange": true}})
}

/// An `add` in partition `DELETED_DATE` with no `path`.
fn add_without_path() -> Value {
    json!({"add": {
        "partitionValues": {"date": DELETED_DATE},
        "size": 1,
        "modificationTime": 0,
        "dataChange": true,
    }})
}

/// A `domainMetadata` with no `domain`.
fn domain_without_name() -> Value {
    json!({"domainMetadata": {"configuration": "{}", "removed": false}})
}

/// A `txn` with no `appId`.
fn txn_without_app_id() -> Value {
    json!({"txn": {"version": 3, "lastUpdated": 0}})
}

/// Detects a conflict of T, configured by `configure` on the read snapshot of `table`.
fn detect(
    table: &WinnerTable,
    configure: impl FnOnce(TxnInputs) -> TxnInputs,
) -> KernelResult<ConflictDetection> {
    let txn = configure(TxnInputs::new(table.read(), UpdateTableOperation::Delete).unwrap());
    detect_conflicts(
        &SyncPlanExecutor::default(),
        &test_engine(),
        table.view(),
        &txn,
    )
}

/// The conflict of a detection, or `None` when there is none.
fn outcome(detection: ConflictDetection) -> Option<Conflict> {
    match detection {
        ConflictDetection::NoConflict(_) => None,
        ConflictDetection::Conflict(conflict) => Some(conflict),
    }
}

fn conflict(version: Version, operation: Option<&str>, kind: ConflictKind) -> Option<Conflict> {
    Some(Conflict {
        version,
        operation: operation.map(str::to_string),
        kind,
    })
}

/// A committer that commits like the file system committer, and cannot list winning commits.
struct UnlistedCommitter(FileSystemCommitter);

impl Committer for UnlistedCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.0.commit(engine, actions, commit_metadata)
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(&self, _engine: &dyn Engine, _metadata: PublishMetadata) -> KernelResult<()> {
        Ok(())
    }
}

/// The conflict view of a commit of T on `table` whose committer cannot list the winners.
fn unlisted_view(table: &WinnerTable) -> ConflictView {
    table
        .read()
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(
            &test_engine(),
            Box::new(UnlistedCommitter(FileSystemCommitter::new())),
        )
        .unwrap()
        .commit(&test_engine())
        .unwrap()
        .unwrap_conflicted()
}

struct InterruptedExecutor;

impl PlanExecutor for InterruptedExecutor {
    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        let result = SyncPlanExecutor::default().execute_op(op)?;
        match result {
            PlanResult::Data(batches) => {
                let error = KernelError::unsupported("interrupted plan result");
                Ok(PlanResult::Data(Box::new(
                    batches.chain(std::iter::once(Err(error))),
                )))
            }
            other => Ok(other),
        }
    }
}

#[test]
fn interrupted_winner_file_stream_fails_detection() {
    let table = WinnerTable::new(&[(1, vec![commit_info("WRITE"), add("f7", DELETED_DATE)])]);
    let inputs = TxnInputs::new(table.read(), UpdateTableOperation::Delete)
        .unwrap()
        .with_reads(Reads::new(ReadScope::Nothing));
    let baseline = detect_conflicts(
        &SyncPlanExecutor::default(),
        &test_engine(),
        table.view(),
        &inputs,
    )
    .unwrap();
    let expected = ConflictDetection::NoConflict(NoConflict { version: 1 });
    assert_eq!(baseline, expected);

    let result = detect_conflicts(&InterruptedExecutor, &test_engine(), table.view(), &inputs);

    let error = result.unwrap_err();
    let unsupported = matches!(error.without_backtrace(), KernelError::Unsupported(_));
    assert!(unsupported);
}

#[derive(Debug, Clone, Copy)]
enum ExpectedError {
    InvalidLog,
    Unsupported,
    Internal,
    InvalidState,
    Parse,
}

fn assert_error<T: std::fmt::Debug>(result: KernelResult<T>, expected: ExpectedError) {
    let error = result.unwrap_err();
    let matches_expected = matches!(
        (error.without_backtrace(), expected),
        (KernelError::InvalidLogSegment(_), ExpectedError::InvalidLog)
            | (KernelError::Unsupported(_), ExpectedError::Unsupported)
            | (KernelError::InternalError(_), ExpectedError::Internal)
            | (
                KernelError::InvalidTransactionState(_),
                ExpectedError::InvalidState
            )
            | (KernelError::ParseError(_, _), ExpectedError::Parse)
    );
    assert!(matches_expected, "unexpected error: {error:?}");
}

// === Check order ===

#[rstest]
#[case::winner_rule_before_earlier_occ_violation(
    vec![
        (1, vec![commit_info("DELETE"), remove(DELETED_FILE, true)]),
        (2, vec![commit_info("WRITE"), protocol()]),
    ],
    Ok(conflict(2, Some("WRITE"), ConflictKind::Winner(WinnerRule::ProtocolChanged))),
)]
#[case::empty_winner_commit_fails_before_later_winner_rule(
    vec![(1, vec![]), (2, vec![commit_info("WRITE"), protocol()])],
    Err(ExpectedError::InvalidLog),
)]
#[case::winner_rule_before_later_manifest_commit(
    vec![
        (1, vec![commit_info("WRITE"), metadata()]),
        (2, vec![commit_info("WRITE"), manifest_checkpoint(2)]),
    ],
    Ok(conflict(1, Some("WRITE"), ConflictKind::Winner(WinnerRule::MetadataChanged))),
)]
#[case::manifest_commit_before_earlier_occ_violation(
    vec![
        (1, vec![commit_info("DELETE"), remove(DELETED_FILE, true)]),
        (2, vec![commit_info("WRITE"), manifest_checkpoint(2)]),
    ],
    Err(ExpectedError::Unsupported),
)]
#[case::occ_violation_with_row_tracking_tombstone_in_winner(
    vec![(
        1,
        vec![
            commit_info("DELETE"),
            remove(DELETED_FILE, true),
            removed_domain(ROW_TRACKING_DOMAIN),
        ],
    )],
    Ok(conflict(1, Some("DELETE"), ConflictKind::File(FileCheck::ReadDelete))),
)]
#[case::read_delete_at_earlier_version_before_read_append_at_later_version(
    vec![
        (1, vec![commit_info("DELETE"), remove(DELETED_FILE, true)]),
        (2, vec![commit_info("WRITE"), add("date=2026-10-01/added.parquet", DELETED_DATE)]),
    ],
    Ok(conflict(1, Some("DELETE"), ConflictKind::File(FileCheck::ReadDelete))),
)]
#[case::read_append_and_read_delete_at_one_version_give_read_append(
    vec![(
        1,
        vec![
            commit_info("WRITE"),
            add("date=2026-10-01/added.parquet", DELETED_DATE),
            remove(DELETED_FILE, true),
        ],
    )],
    Ok(conflict(1, Some("WRITE"), ConflictKind::File(FileCheck::ReadAppend))),
)]
// A winner without `commitInfo` has no operation, which breaks no winner rule.
#[case::winner_without_commit_info_conflicts_without_operation(
    vec![(1, vec![remove(DELETED_FILE, true)])],
    Ok(conflict(1, None, ConflictKind::File(FileCheck::ReadDelete))),
)]
#[case::row_tracking_domain_without_mark_passes(
    vec![(1, vec![commit_info("WRITE"), domain(ROW_TRACKING_DOMAIN, "{}")])],
    Ok(None),
)]
#[case::row_tracking_tombstone_fails_detection(
    vec![(1, vec![commit_info("WRITE"), removed_domain(ROW_TRACKING_DOMAIN)])],
    Err(ExpectedError::Unsupported),
)]
fn check_order(
    #[case] commits: Vec<(Version, Vec<Value>)>,
    #[case] expected: Result<Option<Conflict>, ExpectedError>,
) {
    // GIVEN the winners of the case on a WriteSerializable table, and a T that removes a file of
    // its read scope
    let table = WinnerTable::with_isolation_level("WriteSerializable", &commits);
    let scope = files_scope(table.url(), &[DELETED_FILE], Some(date_is(DELETED_DATE)));
    // WHEN detection checks the winners in version order
    let result = detect(&table, |txn| {
        with_removed(txn.with_reads(Reads::new(scope)), &[DELETED_FILE])
    });
    // THEN the case's expected outcome holds: the first failing check, or no conflict
    match expected {
        Ok(expected) => assert_eq!(outcome(result.unwrap()), expected),
        Err(expected_error) => assert_error(result, expected_error),
    }
}

#[rstest]
#[case::read_nothing_passes_winner_that_adds_and_removes_files(vec![], None)]
#[case::read_app_id_conflicts_with_winner_txn(
    vec!["app-a"],
    conflict(1, Some("DELETE"), ConflictKind::Winner(WinnerRule::TxnConflict)),
)]
fn loser_that_read_nothing(#[case] read_app_ids: Vec<&str>, #[case] expected: Option<Conflict>) {
    let winner = vec![
        commit_info("DELETE"),
        add("f7", DELETED_DATE),
        remove(DELETED_FILE, true),
        txn("app-a"),
    ];
    let table = WinnerTable::new(&[(1, winner)]);
    let result = detect(&table, |txn| {
        txn.with_reads(Reads::new(ReadScope::Nothing).with_app_ids(read_app_ids))
    });
    assert_eq!(outcome(result.unwrap()), expected);
}

#[test]
fn loser_that_read_nothing_and_removes_a_file_fails_detection() {
    let table = WinnerTable::new(&[(1, vec![commit_info("WRITE")])]);
    let result = detect(&table, |txn| {
        with_removed(
            txn.with_reads(Reads::new(ReadScope::Nothing)),
            &[DELETED_FILE],
        )
    });
    assert_error(result, ExpectedError::InvalidState);
}

#[test]
fn alter_table_with_default_inputs_conflicts_with_blind_append_winner() {
    // GIVEN a blind-append winner that adds a file, on a WriteSerializable table
    let blind_append =
        json!({"commitInfo": {"timestamp": 0, "operation": "WRITE", "isBlindAppend": true}});
    let table = WinnerTable::with_isolation_level(
        "WriteSerializable",
        &[(1, vec![blind_append, add("f7", DELETED_DATE)])],
    );
    // WHEN T is an AlterTable with the default inputs
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::AlterTable).unwrap();
    let result = detect_conflicts(
        &SyncPlanExecutor::default(),
        &test_engine(),
        table.view(),
        &txn,
    );
    // THEN the blind append conflicts with T as a read-append
    assert_eq!(
        outcome(result.unwrap()),
        conflict(1, Some("WRITE"), ConflictKind::File(FileCheck::ReadAppend))
    );
}

#[test]
fn no_conflict_reports_the_end_version_of_the_winners() {
    let commits = [
        (1, vec![commit_info("WRITE"), add("f7", OTHER_DATE)]),
        (
            2,
            vec![
                commit_info("DELETE"),
                remove("date=2026-10-02/part-b.parquet", true),
            ],
        ),
    ];
    // GIVEN a winner at version 1 that adds a file of partition `b`, and a winner at version 2
    // that removes another file of partition `b`
    let table = WinnerTable::with_isolation_level("WriteSerializable", &commits);
    let scope = files_scope(table.url(), &[DELETED_FILE], Some(date_is(DELETED_DATE)));
    // WHEN T removes a file of partition `a`, which it read
    let result = detect(&table, |txn| {
        with_removed(txn.with_reads(Reads::new(scope)), &[DELETED_FILE])
    });
    // THEN detection passes and reports version 2, the end version of the winners
    assert_eq!(
        result.unwrap(),
        ConflictDetection::NoConflict(NoConflict { version: 2 })
    );
}

#[rstest]
#[case::table_snapshot_isolation("SnapshotIsolation", false)]
#[case::manifest_commit_loser("WriteSerializable", true)]
fn invalid_loser_fails_detection(
    #[case] isolation_level: &str,
    #[case] writes_manifest_commit: bool,
) {
    let commits = [(1, vec![commit_info("WRITE"), add("f7", DELETED_DATE)])];
    let table = WinnerTable::with_isolation_level(isolation_level, &commits);
    let result = detect(&table, |txn| {
        txn.with_manifest_commit(writes_manifest_commit)
    });
    assert_error(result, ExpectedError::Unsupported);
}

// === Backfill winners ===

#[rstest]
#[case::backfill_re_adds_a_file_that_t_adds(
    "ROW TRACKING BACKFILL",
    &["f1"],
    &["f1"],
    conflict(1, Some("ROW TRACKING BACKFILL"), ConflictKind::Winner(WinnerRule::BackfillConflict)),
)]
#[case::unbackfill_re_adds_a_file_that_t_adds(
    "ROW TRACKING UNBACKFILL",
    &["f1"],
    &["f1"],
    conflict(
        1,
        Some("ROW TRACKING UNBACKFILL"),
        ConflictKind::Winner(WinnerRule::BackfillConflict),
    ),
)]
#[case::backfill_and_t_with_only_new_files_passes("ROW TRACKING BACKFILL", &["f1"], &["f2"], None)]
#[case::write_winner_with_the_same_add_passes("WRITE", &["f1"], &["f1"], None)]
fn backfill_winner_conflicts_only_with_a_t_add_of_the_same_path(
    #[case] operation: &str,
    #[case] winner_adds: &[&str],
    #[case] txn_adds: &[&str],
    #[case] expected: Option<Conflict>,
) {
    let mut actions = vec![commit_info(operation)];
    actions.extend(winner_adds.iter().map(|path| add(path, DELETED_DATE)));
    let table = WinnerTable::new(&[(1, actions)]);
    let result = detect(&table, |txn| {
        with_added(txn.with_reads(Reads::new(ReadScope::Nothing)), txn_adds)
    });
    assert_eq!(outcome(result.unwrap()), expected);
}

// === Malformed winners ===

#[rstest]
#[case::remove_without_path(vec![commit_info("OPTIMIZE"), remove_without_path()])]
#[case::add_without_path(vec![commit_info("WRITE"), add_without_path()])]
#[case::backfill_add_without_path(vec![
    commit_info("ROW TRACKING BACKFILL"),
    add_without_path(),
])]
#[case::domain_without_name(vec![commit_info("WRITE"), domain_without_name()])]
#[case::txn_without_app_id(vec![commit_info("WRITE"), txn_without_app_id()])]
fn winner_with_a_malformed_row_fails_detection(#[case] actions: Vec<Value>) {
    let table = WinnerTable::new(&[(1, actions)]);
    let result = detect(&table, |txn| txn.with_reads(Reads::new(ReadScope::Nothing)));
    assert_error(result, ExpectedError::InvalidLog);
}

/// A plan over winner file rows with the `version`, `path` and `kind` columns of `rows`.
fn file_rows(rows: Vec<Vec<Scalar>>) -> PlanBuilder {
    let schema = StructType::try_new([
        StructField::nullable(VERSION, DataType::LONG),
        StructField::nullable(PATH, DataType::STRING),
        StructField::nullable(KIND, DataType::STRING),
    ])
    .unwrap();
    PlanBuilder::values(Arc::new(schema), rows).unwrap()
}

#[rstest]
#[case::null_version(vec![vec![Scalar::Null(DataType::LONG), "f1".into(), "add".into()]])]
#[case::unknown_kind(vec![vec![1i64.into(), "f1".into(), "copy".into()]])]
fn file_row_without_version_or_known_kind_is_an_internal_error(#[case] rows: Vec<Vec<Scalar>>) {
    let result = ensure_well_formed_files(&SyncPlanExecutor::default(), file_rows(rows));
    assert_error(result, ExpectedError::Internal);
}

#[test]
fn malformed_winner_at_a_later_version_fails_before_an_earlier_conflict() {
    let commits = [
        (1, vec![commit_info("WRITE"), protocol()]),
        (2, vec![commit_info("WRITE"), domain_without_name()]),
    ];
    let table = WinnerTable::new(&commits);
    let result = detect(&table, |txn| txn.with_reads(Reads::new(ReadScope::Nothing)));
    assert_error(result, ExpectedError::InvalidLog);
}

#[test]
fn winner_row_tracking_domain_without_removed_fails_detection() {
    let commits = [(
        1,
        vec![
            commit_info("WRITE"),
            json!({"domainMetadata": {"domain": ROW_TRACKING_DOMAIN, "configuration": "{}"}}),
        ],
    )];
    let table = WinnerTable::new(&commits);
    let result = detect(&table, |txn| txn.with_reads(Reads::new(ReadScope::Nothing)));
    assert_error(result, ExpectedError::InvalidLog);
}

#[rstest]
#[case::files_with_partition_predicate(true)]
#[case::nothing(false)]
fn winner_partition_value_that_doesnt_parse_fails_detection(#[case] reads_files: bool) {
    let commits = [(
        1,
        vec![
            commit_info("WRITE"),
            json!({"add": {
                "path": "date=x/a.parquet",
                "partitionValues": {"date": "not-a-date"},
                "size": 1,
                "modificationTime": 0,
                "dataChange": true,
            }}),
        ],
    )];
    let table = WinnerTable::new(&commits);
    let scope = if reads_files {
        files_scope(table.url(), &[], Some(date_is(DELETED_DATE)))
    } else {
        ReadScope::Nothing
    };
    let result = detect(&table, |txn| txn.with_reads(Reads::new(scope)));
    assert_error(result, ExpectedError::Parse);
}

// === Real tables ===

/// Creates a table partitioned by `part`, with row tracking and in-commit timestamps. At version 1,
/// it has one file in partition `a` and one in partition `b`.
fn kernel_table() -> (Url, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap();
    let engine = test_engine();
    create_table(
        url.as_str(),
        schema_ref! { nullable "id": INTEGER, nullable "part": STRING },
        "Test/1.0",
        true,
    )
    .with_data_layout(DataLayout::partitioned(["part"]))
    .with_table_properties([
        ("delta.enableRowTracking", "true"),
        ("delta.enableInCommitTimestamps", "true"),
    ])
    .build(&engine, Box::new(FileSystemCommitter::new()))
    .unwrap()
    .commit(&engine)
    .unwrap()
    .unwrap_committed();
    let files = [
        ("part=a/file-a.parquet", "a"),
        ("part=b/file-b.parquet", "b"),
    ];
    assert_eq!(commit_adds(&url, "part", &files), 1);
    (url, dir)
}

/// Commits a Kernel WRITE that adds `files` to the latest version of the table at `url`.
///
/// Each file is a `(path, value)` pair, and `value` is its value of partition column `key`.
fn commit_adds(url: &Url, key: &str, files: &[(&str, &str)]) -> Version {
    let engine = test_engine();
    let snapshot = Snapshot::builder_for(url.as_str()).build(&engine).unwrap();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    for (path, value) in files {
        let batch = partitioned_add_batch(txn.add_files_schema(), key, path, value);
        txn.add_files(Box::new(batch));
    }
    txn.commit(&engine)
        .unwrap()
        .unwrap_committed()
        .commit_version()
}

fn snapshot_at(url: &Url, version: Version) -> SnapshotRef {
    Snapshot::builder_for(url.as_str())
        .at_version(version)
        .build(&test_engine())
        .unwrap()
}

/// The `path` values that a scan of `snapshot` returns for `predicate`, as written in the log.
fn scan_paths(snapshot: &SnapshotRef, predicate: Option<PredicateRef>) -> Vec<String> {
    let engine = test_engine();
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(predicate)
        .build()
        .unwrap();
    let mut paths = Vec::new();
    for metadata in scan.scan_metadata(&engine).unwrap() {
        paths = metadata
            .unwrap()
            .visit_scan_files(paths, |paths: &mut Vec<String>, file: ScanStateFile| {
                paths.push(file.path)
            })
            .unwrap();
    }
    paths
}

/// Sets `delta.isolationLevel` to `level` in a metadata commit after the latest version of the
/// table at `url`. Kernel refuses to set the property, so the commit is written by hand.
fn set_isolation_level(url: &Url, level: &str) {
    let mut metadata = read_actions_from_commit(url, 0, "metaData")
        .unwrap()
        .remove(0);
    metadata["configuration"]["delta.isolationLevel"] = level.into();
    let latest = Snapshot::builder_for(url.as_str())
        .build(&test_engine())
        .unwrap()
        .version();
    // The table has in-commit timestamps, so the commit carries one.
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let commit_info = json!({"commitInfo": {
        "inCommitTimestamp": now_ms,
        "timestamp": now_ms,
        "operation": "SET TBLPROPERTIES",
    }});
    let body = [
        commit_info.to_string(),
        json!({ "metaData": metadata }).to_string(),
    ]
    .join("\n");
    let store = LocalFileSystem::new();
    futures::executor::block_on(add_commit(url.as_str(), &store, latest + 1, body)).unwrap();
}

/// The `rowIdHighWaterMark` of the row-tracking domain that commit `version` writes.
fn row_id_high_water_mark(url: &Url, version: Version) -> i64 {
    let domains = read_actions_from_commit(url, version, "domainMetadata").unwrap();
    let domain = domains
        .iter()
        .find(|domain| domain["domain"] == "delta.rowTracking")
        .unwrap();
    let configuration: Value =
        serde_json::from_str(domain["configuration"].as_str().unwrap()).unwrap();
    configuration["rowIdHighWaterMark"].as_i64().unwrap()
}

/// The `baseRowId` of the add action of `path` in commit `version`.
fn base_row_id(url: &Url, version: Version, path: &str) -> i64 {
    let adds = read_actions_from_commit(url, version, "add").unwrap();
    let add = adds.iter().find(|add| add["path"] == path).unwrap();
    add["baseRowId"].as_i64().unwrap()
}

/// The `inCommitTimestamp` of commit `version`.
fn in_commit_timestamp(url: &Url, version: Version) -> i64 {
    let commit_info = read_actions_from_commit(url, version, "commitInfo").unwrap();
    commit_info[0]["inCommitTimestamp"].as_i64().unwrap()
}

// === Winners that the committer cannot list ===

#[test]
fn detection_fails_for_a_view_without_winners() {
    let table = WinnerTable::new(&[(1, vec![commit_info("WRITE")])]);
    let view = unlisted_view(&table);
    let txn = TxnInputs::new(table.read(), UpdateTableOperation::Delete).unwrap();
    let result = detect_conflicts(&SyncPlanExecutor::default(), &test_engine(), &view, &txn);
    assert_error(result, ExpectedError::Unsupported);
}
