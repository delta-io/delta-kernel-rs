//! Conflict detection with winners from real tables.

use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::{LogPath, WinningCommit, WinningCommits};
use rstest::rstest;
use test_utils::{TestCatalogCommitter, add_staged_commit};

use super::end_to_end::{
    commit_expecting_conflict, delete_partition_a, detect_winners, removal_attempt,
};
use super::*;
use crate::occ::ConflictKind::File;
use crate::occ::winner_facts::{WinnerFacts, read_winner_facts};

struct CatalogConflictCommitter {
    accepted: LogPath,
}

impl Committer for CatalogConflictCommitter {
    fn commit(
        &self,
        _engine: &dyn Engine,
        _actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        Ok(CommitResponse::Conflict {
            version: metadata.version(),
        })
    }

    fn get_winning_commits(
        &self,
        _engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> delta_kernel::Result<WinningCommits> {
        Ok(WinningCommits::try_new(
            table_root,
            conflict_version,
            conflict_version,
            vec![WinningCommit::new(self.accepted.clone())],
        )?)
    }

    fn is_catalog_committer(&self) -> bool {
        true
    }

    fn publish(&self, _engine: &dyn Engine, _metadata: PublishMetadata) -> KernelResult<()> {
        Ok(())
    }
}

#[rstest]
fn occ_uses_only_the_ratified_staged_winner(#[values(false, true)] accepted_conflicts: bool) {
    // GIVEN: two staged commits at one version and a catalog that accepted one of them.
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap();
    let engine = test_engine();
    let snapshot = create_table(
        url.as_str(),
        schema_ref! { nullable "id": INTEGER },
        "Test/1.0",
        true,
    )
    .with_table_properties([("delta.feature.catalogManaged", "supported")])
    .build(&engine)
    .unwrap()
    .commit(&engine, &TestCatalogCommitter)
    .unwrap()
    .unwrap_post_commit_snapshot();
    let store = LocalFileSystem::new();
    let accepted_app = if accepted_conflicts {
        "read-app"
    } else {
        "other-app"
    };
    let rejected_app = if accepted_conflicts {
        "other-app"
    } else {
        "read-app"
    };
    let timestamp = snapshot.reader().get_timestamp(&engine).unwrap() + 1;
    let mut accepted_info = commit_info("WRITE");
    accepted_info["commitInfo"]["inCommitTimestamp"] = json!(timestamp);
    accepted_info["commitInfo"]["txnId"] = json!("00000000-0000-4000-8000-000000000001");
    let mut rejected_info = accepted_info.clone();
    rejected_info["commitInfo"]["txnId"] = json!("00000000-0000-4000-8000-000000000002");
    let accepted_body = format!("{}\n{}", accepted_info, txn(accepted_app));
    let rejected_body = format!("{}\n{}", rejected_info, txn(rejected_app));
    let accepted_path = futures::executor::block_on(add_staged_commit(
        url.as_str(),
        &store,
        1,
        accepted_body.clone(),
    ))
    .unwrap();
    let rejected_path =
        futures::executor::block_on(add_staged_commit(url.as_str(), &store, 1, rejected_body))
            .unwrap();
    let accepted = LogPath::from_commit_filename(
        url.clone(),
        1,
        accepted_path.filename().unwrap(),
        0,
        accepted_body.len() as u64,
    )
    .unwrap();
    let paths_differ = accepted_path != rejected_path;
    assert!(paths_differ);
    let published_path = dir.path().join("_delta_log/00000000000000000001.json");
    let published_exists = published_path.exists();
    assert!(!published_exists);
    let inputs = TxnInputs::new(&snapshot, UpdateTableOperation::Write)
        .unwrap()
        .with_reads(Reads::new(ReadScope::Nothing).with_app_ids(["read-app"]));
    let loser = snapshot
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine)
        .unwrap();

    // WHEN: detection checks the catalog's accepted winner.
    let view = loser
        .commit(&engine, &CatalogConflictCommitter { accepted })
        .unwrap()
        .unwrap_conflicted();
    let actual = outcome(detect_winners(&view, &inputs).unwrap());

    // THEN: the accepted commit's app ID determines the outcome.
    let expected = if accepted_conflicts {
        conflict(
            1,
            Some("WRITE"),
            ConflictKind::Winner(WinnerRule::TxnConflict),
        )
    } else {
        None
    };
    assert_eq!(actual, expected);
}

/// Removes every file of `snapshot` in a transaction with `operation`. Returns the transaction, and
/// the inputs of T that declare every file as a file it read.
fn remove_all_files(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    operation: UpdateTableOperation,
) -> (Transaction, TxnInputs) {
    let data_change = operation != UpdateTableOperation::Optimize;
    removal_attempt(snapshot, engine, None, operation, data_change)
}

/// The facts of the winners of `view`, for a T that read `read`.
fn winner_facts_of(view: &ConflictView, read: &SnapshotRef) -> Vec<WinnerFacts> {
    let read_partition_columns = read.table_configuration().metadata().partition_columns();
    read_winner_facts(&SyncPlanExecutor::default(), view, read_partition_columns).unwrap()
}

// === Kernel-written winners ===

#[test]
fn kernel_winners_pass_detection_and_keep_their_operations() {
    // Both winners append to partition `b`, so T, which removes partition `a`, passes.
    let (url, _dir) = kernel_table();
    let engine = test_engine();
    let (loser, inputs) = delete_partition_a(&snapshot_at(&url, 1), &engine);
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner-1.parquet", "b")]),
        2
    );
    assert_eq!(
        commit_adds(&url, "part", &[("part=b/winner-2.parquet", "b")]),
        3
    );
    // WHEN T commits, and the conflict view lists the two kernel winners
    let view = commit_expecting_conflict(loser, &engine);
    // THEN the view starts at the first winner, and detection finds no conflict
    let start_version = view.winners().start_version();
    assert_eq!(start_version, 2);
    assert_eq!(
        detect_winners(&view, &inputs).unwrap(),
        ConflictDetection::NoConflict(NoConflict { version: 3 })
    );
    // THEN the facts list both winners, and each keeps its WRITE operation
    let facts = winner_facts_of(&view, &snapshot_at(&url, 1));
    assert_eq!(Vec::from_iter(facts.iter().map(|f| f.version)), [2, 3]);
    for fact in &facts {
        // `commit_adds` doesn't call `with_blind_append`.
        assert_eq!(fact.operation.as_deref(), Some("WRITE"));
        assert!(!fact.is_blind_append);
    }
}

#[rstest]
#[case::predicate_on_physical_name_matches(
    "x",
    conflict(1, Some("WRITE"), File(FileCheck::ReadAppend))
)]
#[case::other_partition_value_passes("y", None)]
fn kernel_append_matches_physical_partition_column(
    #[case] predicate_value: &str,
    #[case] expected: Option<Conflict>,
) {
    // `partition_cm/name` uses name-mode column mapping, so the partition column has a physical
    // name. The winner adds a file under that name, and T's predicate must use it too.
    let (url, _dir) = copy_table("partition_cm/name").unwrap();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 0);
    let physical = snapshot
        .schema()
        .field("category")
        .unwrap()
        .physical_name(ColumnMappingMode::Name)
        .to_string();
    // The predicate names the physical column, so the read files take it as given.
    let predicate: PredicateRef =
        Arc::new(Expression::column([physical.as_str()]).eq(lit(predicate_value)));
    let partition_schema = Arc::new(
        StructType::try_new([StructField::nullable(physical.clone(), DataType::STRING)]).unwrap(),
    );
    let files = ReadFiles::new(vec![], partition_schema, 0, url.clone())
        .with_partition_predicate(predicate);
    let inputs = TxnInputs::new(&snapshot, UpdateTableOperation::Delete)
        .unwrap()
        .with_reads(Reads::new(ReadScope::Files(files)));
    let loser = snapshot
        .clone()
        .update_table(UpdateTableOperation::Delete, "Test/1.0", true)
        .build(&engine)
        .unwrap();
    commit_adds(&url, &physical, &[("added.parquet", "x")]);
    let view = commit_expecting_conflict(loser, &engine);
    assert_eq!(outcome(detect_winners(&view, &inputs).unwrap()), expected);
}

// === Fixture-table winners ===

// A DV update removes a file and adds it back with the same path. The re-added file is a non-blind
// add, so a DELETE conflicts on the add. An OPTIMIZE drops to SnapshotIsolation, so only the
// removal conflicts.
#[rstest]
#[case::dv_update_with_commit_info_removes_read_file_for_optimize(
    "table-with-dv-small",
    0,
    UpdateTableOperation::Optimize,
    conflict(1, Some("DELETE"), File(FileCheck::ReadDelete))
)]
#[case::dv_update_with_commit_info_appends_for_delete(
    "table-with-dv-small",
    0,
    UpdateTableOperation::Delete,
    conflict(1, Some("DELETE"), File(FileCheck::ReadAppend))
)]
// Version 3 is an OPTIMIZE with `dataChange=false`. It removes both files that T read at version 2.
// Delta Spark's read-delete check does not depend on `dataChange`, and an OPTIMIZE loser skips the
// add check.
#[case::optimize_removes_read_files_under_snapshot_isolation(
    "cdf-table-with-cdc-and-dvs",
    2,
    UpdateTableOperation::Optimize,
    conflict(3, Some("OPTIMIZE"), File(FileCheck::ReadDelete))
)]
fn fixture_loser_that_read_every_file(
    #[case] table: &str,
    #[case] read_version: Version,
    #[case] operation: UpdateTableOperation,
    #[case] expected: Option<Conflict>,
) {
    let (url, _tmp) = copy_table(table).unwrap();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, read_version);
    let (loser, inputs) = remove_all_files(&snapshot, &engine, operation);
    let view = commit_expecting_conflict(loser, &engine);
    assert_eq!(outcome(detect_winners(&view, &inputs).unwrap()), expected);
}

#[test]
fn cdc_only_winners_pass_and_keep_their_operations() {
    // Each winner has only `commitInfo` and `cdc` actions. Delta Spark does not count `cdc` as an
    // add or a remove.
    let (url, _tmp) = copy_table("cdf-table-update-ops").unwrap();
    let engine = test_engine();
    let snapshot = snapshot_at(&url, 0);
    let (loser, inputs) = remove_all_files(&snapshot, &engine, UpdateTableOperation::Delete);
    // WHEN T commits after the two CDC-only winners
    let view = commit_expecting_conflict(loser, &engine);
    // THEN detection finds no conflict, and the winners keep their operations and are not blind
    // appends
    assert_eq!(outcome(detect_winners(&view, &inputs).unwrap()), None);
    let facts = winner_facts_of(&view, &snapshot);
    let operations = Vec::from_iter(facts.iter().map(|f| f.operation.as_deref()));
    assert_eq!(operations, [Some("Manual Update"), Some("Manual Update")]);
    assert!(facts.iter().all(|f| !f.is_blind_append));
}
