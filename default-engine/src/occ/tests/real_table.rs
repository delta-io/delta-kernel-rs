use delta_kernel::LogPath;
use delta_kernel::committer::{WinningCommit, WinningCommits};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use rstest::rstest;
use test_utils::{TestCatalogCommitter, add_staged_commit};

use super::end_to_end::{commit_expecting_conflict, detect_winners};
use super::*;
use crate::occ::ConflictKind::File;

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
            vec![WinningCommit {
                version: conflict_version,
                log_path: self.accepted.clone(),
            }],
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
    .build(&engine, Box::new(TestCatalogCommitter))
    .unwrap()
    .commit(&engine)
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
        .build(&engine, Box::new(CatalogConflictCommitter { accepted }))
        .unwrap();

    // WHEN: detection checks the catalog's accepted winner.
    let view = commit_expecting_conflict(loser, &engine);
    let actual = outcome(detect_winners(&engine, &view, &inputs).unwrap());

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
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    commit_adds(&url, &physical, &[("added.parquet", "x")]);
    let view = commit_expecting_conflict(loser, &engine);
    assert_eq!(
        outcome(detect_winners(&engine, &view, &inputs).unwrap()),
        expected
    );
}
