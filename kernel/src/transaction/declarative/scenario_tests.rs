//! Declarative commit scenarios on a table with deletion vectors and row tracking.
//!
//! The base table has one file `f` of 10 rows. The deletion vector of `f` is {2}. A transaction
//! reads the snapshot it is built on.
//!
//! A retry is the same `Transaction` value, with its `txnId`. A transaction built again on a
//! newer snapshot is a new transaction, with a new `txnId`. Some scenarios build a new transaction
//! that stages the relations of an earlier one.

use rstest::rstest;
use serde_json::Value;
use tempfile::TempDir;
use url::Url;

use super::test_utils::{
    assert_no_version_written, commit_actions, create_test_table, create_test_table_with,
    declarative_append, declarative_append_with, imperative_append, inline_dv, removes_ref,
    scan_files, stage_add, stage_new_dv, stage_scan_rows,
};
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::{ScopedSyncPlanExecutor, SyncPlanExecutor};
use crate::plans::RelationRef;
use crate::schema::schema_ref;
use crate::snapshot::Snapshot;
use crate::transaction::data_layout::DataLayout;
use crate::transaction::{CommitFailure, CommitResult, Declarative, Transaction, UpdateTable};
use crate::unit_test_utils::assert_result_error_with_message;
use crate::{Engine, FilteredEngineData, KernelError, KernelResult, KernelResultIterator, Result};

/// A committer that implements only `commit`. Its declarative commits use the trait's default
/// `commit_declarative`.
struct ImperativeOnlyCommitter {
    inner: FileSystemCommitter,
}

impl Committer for ImperativeOnlyCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.inner.commit(engine, actions, commit_metadata)
    }

    fn is_catalog_committer(&self) -> bool {
        self.inner.is_catalog_committer()
    }

    fn publish(&self, engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        self.inner.publish(engine, publish_metadata)
    }
}

/// A change to `f` that a later commit of `f` can reject with `FileGone`.
#[derive(Clone)]
enum ChangeToF {
    Remove(RelationRef),
    DvUpdate {
        new_dvs: RelationRef,
        existing_files: RelationRef,
    },
}

impl ChangeToF {
    /// Stages this change on `txn`.
    fn stage(&self, txn: &mut Transaction<UpdateTable, Declarative>) {
        match self {
            Self::Remove(files) => txn.remove_files_ref(files.clone()),
            Self::DvUpdate {
                new_dvs,
                existing_files,
            } => txn.update_deletion_vectors_ref(new_dvs.clone(), existing_files.clone()),
        }
    }
}

/// The rows that the scan of the latest snapshot of the table at `url` deletes from `path`.
fn deleted_rows(url: &Url, engine: &SyncEngine, path: &str) -> Result<Vec<u64>> {
    let snapshot = Snapshot::builder_for(url.clone()).build(engine)?;
    let file = scan_files(&snapshot, engine)?
        .into_iter()
        .find(|file| file.path == path)
        .ok_or_else(|| KernelError::generic(format!("The snapshot has no file {path}")))?;
    Ok(file.dv_info.get_row_indexes(engine, url)?.unwrap_or_default())
}

/// Commits a deletion vector of `f` that deletes `rows`, on the latest snapshot of the table at
/// `url`.
fn commit_f_deletion_vector(
    url: &Url,
    engine: &SyncEngine,
    executor: &ScopedSyncPlanExecutor,
    rows: &[u64],
) -> Result<()> {
    let snapshot = Snapshot::builder_for(url.clone()).build(engine)?;
    let mut dv = declarative_append(url, engine)?;
    dv.ack_row_tracking_preservation();
    dv.update_deletion_vectors_ref(
        stage_new_dv(executor, "f", &inline_dv(rows)?)?,
        stage_scan_rows(executor, engine, &snapshot)?,
    );
    dv.commit_declarative(engine, executor)?.unwrap_committed();
    Ok(())
}

/// The add action of `path` in commit `version`.
fn add_of(url: &Url, version: u64, path: &str) -> Result<Value> {
    commit_actions(url, version, "add")?
        .into_iter()
        .find(|add| add["path"] == path)
        .ok_or_else(|| {
            KernelError::generic(format!("Commit {version} has no add of {path}")).into()
        })
}

/// Commits an add of `f` of 10 rows, at the version after the table's latest version.
fn add_file_f(url: &Url, engine: &SyncEngine, executor: &ScopedSyncPlanExecutor) -> Result<()> {
    let mut add = declarative_append(url, engine)?;
    let stats_schema = add.stats_schema()?;
    add.add_files_ref(stage_add(executor, &stats_schema, "f", 10, Some(10))?);
    add.commit_declarative(engine, executor)?.unwrap_committed();
    Ok(())
}

/// Creates the base table at version 2. Version 1 adds `f`, and version 2 gives `f` the deletion
/// vector {2}.
fn base_table(engine: &SyncEngine, executor: &ScopedSyncPlanExecutor) -> Result<(Url, TempDir)> {
    let (url, dir) = create_test_table(&[
        ("delta.enableDeletionVectors", "true"),
        ("delta.enableRowTracking", "true"),
    ])?;
    add_file_f(&url, engine, executor)?;
    commit_f_deletion_vector(&url, engine, executor, &[2])?;

    assert_eq!(deleted_rows(&url, engine, "f")?, vec![2]);
    Ok((url, dir))
}

#[test]
fn first_attempt_replaces_the_deletion_vector_and_commits() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;

    let mut txn = declarative_append(&url, &engine)?;
    txn.ack_row_tracking_preservation();
    txn.update_deletion_vectors_ref(
        stage_new_dv(&executor, "f", &inline_dv(&[2, 5, 7])?)?,
        stage_scan_rows(&executor, &engine, &snapshot)?,
    );
    txn.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    assert_eq!(deleted_rows(&url, &engine, "f")?, vec![2, 5, 7]);
    Ok(())
}

#[rstest]
#[case::dv_update(false)]
#[case::remove(true)]
fn winner_removal_of_a_file_fails_a_later_change_to_it_with_file_gone(
    #[case] stages_remove: bool,
) -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    // The transaction reads `f` at version 2, before the winner removes it.
    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let change = if stages_remove {
        ChangeToF::Remove(removes_ref(&executor, &["f"])?)
    } else {
        ChangeToF::DvUpdate {
            new_dvs: stage_new_dv(&executor, "f", &inline_dv(&[2, 5, 7])?)?,
            existing_files: stage_scan_rows(&executor, &engine, &read_snapshot)?,
        }
    };
    let mut txn = declarative_append(&url, &engine)?;
    txn.ack_row_tracking_preservation();
    change.stage(&mut txn);

    // A winner removes `f` at version 3.
    let mut winner = imperative_append(&url, &engine)?;
    winner.ack_row_tracking_preservation();
    for metadata in read_snapshot
        .scan_builder()
        .build()?
        .scan_metadata(&engine)?
    {
        winner.remove_files(metadata?.scan_files);
    }
    winner.commit(&engine)?.unwrap_committed();

    let CommitResult::Conflicted(conflicted) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a conflicted commit").into());
    };
    assert_eq!(conflicted.conflict_version(), 3);
    assert_eq!(conflicted.winning_commits().start_version(), 3);

    // A transaction built on version 3, where `f` is gone, stages the same change.
    let mut rebuilt = declarative_append(&url, &engine)?;
    rebuilt.ack_row_tracking_preservation();
    change.stage(&mut rebuilt);
    let CommitResult::Failed(failure) = rebuilt.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a failed commit").into());
    };
    assert_eq!(
        failure,
        CommitFailure::FileGone {
            file_id: "f".to_string()
        }
    );
    assert_no_version_written(&url, 4)
}

#[test]
fn restoring_a_row_after_a_winner_deletes_another_fails_a_rebuilt_transaction_with_cannot_rebase()
-> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    // The transaction reads `f` at version 2, where the deletion vector of `f` is {2}.
    let read_files = stage_scan_rows(
        &executor,
        &engine,
        &Snapshot::builder_for(url.clone()).build(&engine)?,
    )?;
    // The transaction sets the deletion vector of `f` to the empty set.
    let restored = stage_new_dv(&executor, "f", &inline_dv(&[])?)?;

    let mut txn = declarative_append(&url, &engine)?;
    txn.ack_row_tracking_preservation();
    txn.update_deletion_vectors_ref(restored.clone(), read_files.clone());

    // The winner sets the deletion vector of `f` to {2, 3} at version 3.
    commit_f_deletion_vector(&url, &engine, &executor, &[2, 3])?;

    let CommitResult::Conflicted(_) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a conflicted commit").into());
    };

    // A transaction built on version 3 stages the same deletion vector and reads.
    let mut rebuilt = declarative_append(&url, &engine)?;
    rebuilt.ack_row_tracking_preservation();
    rebuilt.update_deletion_vectors_ref(restored, read_files);
    let CommitResult::Failed(failure) = rebuilt.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a failed commit").into());
    };
    assert_eq!(
        failure,
        CommitFailure::CannotRebase {
            file_id: "f".to_string()
        }
    );
    assert_eq!(deleted_rows(&url, &engine, "f")?, vec![2, 3]);
    assert_no_version_written(&url, 4)
}

#[test]
fn file_added_with_a_dv_update_after_a_winner_gets_row_ids_above_the_winner() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;

    // The transaction is built on version 2. It adds `t` of 3 rows and changes the deletion
    // vector of `f` to {2, 5}.
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let mut txn = declarative_append(&url, &engine)?;
    txn.ack_row_tracking_preservation();
    let stats_schema = txn.stats_schema()?;
    let add_t = stage_add(&executor, &stats_schema, "t", 10, Some(3))?;
    let dv_f = stage_new_dv(&executor, "f", &inline_dv(&[2, 5])?)?;
    let read_f = stage_scan_rows(&executor, &engine, &snapshot)?;
    txn.add_files_ref(add_t.clone());
    txn.update_deletion_vectors_ref(dv_f.clone(), read_f.clone());

    // A winner adds `w` of 5 rows at version 3. Its row IDs are 10 to 14.
    let mut winner = declarative_append(&url, &engine)?;
    let winner_stats = winner.stats_schema()?;
    winner.add_files_ref(stage_add(&executor, &winner_stats, "w", 10, Some(5))?);
    winner
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let CommitResult::Conflicted(conflicted) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a conflicted commit").into());
    };
    assert_eq!(conflicted.conflict_version(), 3);

    // A transaction built on version 3 stages the same relations. The high-water mark is 14 after
    // the winner, so `t` starts at 15.
    let mut rebuilt = declarative_append(&url, &engine)?;
    rebuilt.ack_row_tracking_preservation();
    rebuilt.add_files_ref(add_t);
    rebuilt.update_deletion_vectors_ref(dv_f, read_f);
    rebuilt
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    assert_eq!(add_of(&url, 3, "w")?["baseRowId"], 10);
    assert_eq!(add_of(&url, 4, "t")?["baseRowId"], 15);

    let original = add_of(&url, 1, "f")?;
    let rewritten = add_of(&url, 4, "f")?;
    assert_eq!(rewritten["baseRowId"], original["baseRowId"]);
    assert_eq!(
        rewritten["defaultRowCommitVersion"],
        original["defaultRowCommitVersion"]
    );
    assert_eq!(deleted_rows(&url, &engine, "f")?, vec![2, 5]);
    Ok(())
}

/// A table, or a committer, that a declarative commit rejects.
#[derive(Debug, Clone, Copy)]
enum Rejected {
    /// An append-only table, with a deletion vector update of `f`.
    AppendOnlyDvUpdate,
    /// A change data feed table, with an add and a remove.
    ChangeDataFeedAddAndRemove,
    /// An Iceberg compatible V3 table, with a remove of `f`.
    IcebergV3Remove,
    /// A clustered table, with an add that has no clustering statistics.
    ClusteredAddWithoutStats,
    /// A committer that does not override `commit_declarative`.
    DefaultCommitDeclarative,
}

#[rstest]
#[case::append_only_dv_update(
    Rejected::AppendOnlyDvUpdate,
    "Append-only table cannot change the deletion vector"
)]
#[case::change_data_feed_add_and_remove(
    Rejected::ChangeDataFeedAddAndRemove,
    "Cannot add and remove data in the same transaction when Change Data Feed is enabled"
)]
#[case::iceberg_compat_v3_remove(
    Rejected::IcebergV3Remove,
    "Remove actions are not yet supported on tables with icebergCompatV3 enabled"
)]
#[case::clustered_add_without_statistics(
    Rejected::ClusteredAddWithoutStats,
    "is missing statistics"
)]
#[case::committer_without_commit_declarative(
    Rejected::DefaultCommitDeclarative,
    "This committer does not support declarative commits"
)]
fn rejected_commit_fails_with_its_error_and_writes_nothing(
    #[case] rejected: Rejected,
    #[case] message: &str,
) -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = match rejected {
        Rejected::AppendOnlyDvUpdate => create_test_table(&[
            ("delta.appendOnly", "true"),
            ("delta.enableDeletionVectors", "true"),
        ])?,
        Rejected::ChangeDataFeedAddAndRemove => {
            create_test_table(&[("delta.enableChangeDataFeed", "true")])?
        }
        Rejected::IcebergV3Remove => create_test_table(&[
            ("delta.enableIcebergCompatV3", "true"),
            ("delta.columnMapping.mode", "name"),
        ])?,
        Rejected::ClusteredAddWithoutStats => create_test_table_with(
            schema_ref! { nullable "id": LONG },
            DataLayout::clustered(["id"]),
            &[],
        )?,
        Rejected::DefaultCommitDeclarative => create_test_table(&[])?,
    };
    if matches!(
        rejected,
        Rejected::AppendOnlyDvUpdate
            | Rejected::ChangeDataFeedAddAndRemove
            | Rejected::IcebergV3Remove
    ) {
        add_file_f(&url, &engine, &executor)?;
    }

    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let next_version = snapshot.version() + 1;
    let mut txn = match rejected {
        Rejected::DefaultCommitDeclarative => declarative_append_with(
            &url,
            &engine,
            Box::new(ImperativeOnlyCommitter {
                inner: FileSystemCommitter::new(),
            }),
        )?,
        _ => declarative_append(&url, &engine)?,
    };
    txn.ack_row_tracking_preservation();
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(&executor, &stats_schema, "a", 10, Some(1))?);
    match rejected {
        Rejected::AppendOnlyDvUpdate => txn.update_deletion_vectors_ref(
            stage_new_dv(&executor, "f", &inline_dv(&[2, 5])?)?,
            stage_scan_rows(&executor, &engine, &snapshot)?,
        ),
        Rejected::ChangeDataFeedAddAndRemove | Rejected::IcebergV3Remove => {
            txn.remove_files_ref(removes_ref(&executor, &["f"])?)
        }
        Rejected::ClusteredAddWithoutStats | Rejected::DefaultCommitDeclarative => {}
    }

    assert_result_error_with_message(txn.commit_declarative(&engine, &executor), message);
    assert_no_version_written(&url, next_version)
}
