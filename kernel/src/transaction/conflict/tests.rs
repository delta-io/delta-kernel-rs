use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rstest::rstest;
use rstest_reuse::apply;
use tempfile::TempDir;
use url::Url;

use super::test_utils::{copy_small_table, latest_snapshot, write_txn};
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use crate::engine::sync::SyncEngine;
use crate::engine_data::FilteredEngineData;
#[cfg(feature = "declarative-plans")]
use crate::plans::RelationRef;
use crate::schema::schema_ref;
use crate::transaction::create_table::create_table;
use crate::transaction::test_utils::{TransactionTestHelper, test_all_txn_modes};
use crate::transaction::{CreateTable, Transaction, UpdateTableOperation};
use crate::unit_test_utils::assert_result_error_with_message;
use crate::{
    Engine, Error, KernelError, KernelResult, KernelResultIterator, Result, Version, WinningCommits,
};

type Listing = Box<dyn Fn(&dyn Engine, &Url, Version) -> Result<WinningCommits> + Send>;

/// Reports a conflict without writing the commit, and lists the winners with `listing`.
/// The conflict is reported at the attempted version unless `reported_version` is set.
struct ConflictingCommitter {
    listing: Listing,
    reported_version: Option<Version>,
}

impl ConflictingCommitter {
    fn new(listing: Listing) -> Self {
        Self {
            listing,
            reported_version: None,
        }
    }

    fn reporting(reported_version: Version, listing: Listing) -> Self {
        Self {
            listing,
            reported_version: Some(reported_version),
        }
    }

    fn conflict(&self, commit_metadata: &CommitMetadata) -> CommitResponse {
        CommitResponse::Conflict {
            version: self
                .reported_version
                .unwrap_or_else(|| commit_metadata.version()),
        }
    }
}

/// Writes its commit through `FileSystemCommitter`, then reports `Conflict` at the same version.
/// This models a client that resends a write whose first attempt landed.
struct LandedThenConflictCommitter;

impl Committer for LandedThenConflictCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let version = commit_metadata.version();
        FileSystemCommitter::new().commit(engine, actions, commit_metadata)?;
        Ok(CommitResponse::Conflict { version })
    }

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> Result<WinningCommits> {
        FileSystemCommitter::new().get_winning_commits(engine, table_root, conflict_version)
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        Ok(())
    }
}

impl Committer for ConflictingCommitter {
    fn commit(
        &self,
        _engine: &dyn Engine,
        _actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        Ok(self.conflict(&commit_metadata))
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        _engine: &dyn Engine,
        _actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        Ok(self.conflict(&commit_metadata))
    }

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> Result<WinningCommits> {
        (self.listing)(engine, table_root, conflict_version)
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        Ok(())
    }
}

/// Sets up the small table of [`copy_small_table`] with a sync engine.
fn setup_table() -> Result<(Arc<dyn Engine>, Url, TempDir)> {
    let (url, tempdir) = copy_small_table()?;
    Ok((Arc::new(SyncEngine::new()), url, tempdir))
}

fn listing_io_error() -> KernelError {
    KernelError::IOError(std::io::Error::other("simulated listing error"))
}

/// Commits an empty write on the latest version of the table and returns its version.
fn commit_winner(engine: &dyn Engine, url: &Url) -> Result<Version> {
    let snapshot = latest_snapshot(engine, url)?;
    let committed = write_txn(engine, &snapshot)?
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_committed();
    Ok(committed.commit_version())
}

/// Lists the winners from the table's own published commits.
fn fs_listing() -> Listing {
    Box::new(|engine, table_root, version| {
        FileSystemCommitter::new().get_winning_commits(engine, table_root, version)
    })
}

// === Conflict view from commit ===

#[test]
fn conflict_view_lists_the_winners_after_a_real_conflict() -> Result<()> {
    // GIVEN: A transaction on version 0, and winners at versions 1 and 2 written before its commit.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    assert_eq!(commit_winner(engine, &url)?, 1);
    assert_eq!(commit_winner(engine, &url)?, 2);

    // WHEN: The transaction commits and conflicts with the first winner.
    let conflicted = txn
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_conflicted();

    // THEN: The view lists both winners, from version 1 to version 2.
    let winners = conflicted.winners();
    assert_eq!((winners.start_version(), winners.end_version()), (1, 2));
    let commits: Vec<_> = winners
        .commits()
        .iter()
        .map(|winner| (winner.version(), winner.file_meta().location.clone()))
        .collect();
    let expected: Vec<_> = (1..=2)
        .map(|version| (version, url.join(&format!("_delta_log/{version:020}.json"))))
        .map(|(version, location)| (version, location.unwrap()))
        .collect();
    assert_eq!(commits, expected);
    Ok(())
}

#[test]
fn resent_write_that_landed_is_the_first_winner() -> Result<()> {
    // GIVEN: A transaction with an app ID, and a committer that resends a write that landed.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?
        .with_transaction_id("app-1".to_string(), 1 /* version */);

    // WHEN: The commit lands at version 1 and reports a conflict at version 1.
    let conflicted = txn
        .commit(engine, &LandedThenConflictCommitter)?
        .unwrap_conflicted();

    // THEN: The first winner is the transaction's own commit, and the app ID holds version 1.
    let winners = conflicted.winners();
    assert_eq!(winners.start_version(), 1);

    // The recipe on `ConflictView`: the attempt landed when the app ID holds the version.
    let fresh = latest_snapshot(engine, &url)?;
    assert_eq!(fresh.reader().get_app_id_version("app-1", engine)?, Some(1));
    Ok(())
}

#[test]
fn listing_error_is_returned_and_the_commit_fails() -> Result<()> {
    // GIVEN: A committer whose winner listing fails with an IO error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listing: Listing = Box::new(|_, _, _| Err(listing_io_error().into()));
    let committer = ConflictingCommitter::new(listing);
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;

    // WHEN: The conflicting commit lists the winners.
    let error = txn.commit(engine, &committer).unwrap_err();

    // THEN: The commit fails with the listing error, and gives no view.
    assert!(
        matches!(
            &error,
            Error::Kernel(inner) if matches!(inner.without_backtrace(), KernelError::IOError(_))
        ),
        "unexpected error: {error}"
    );
    Ok(())
}

#[test]
fn winners_of_another_table_are_an_error() -> Result<()> {
    // GIVEN: A winner on another table, which the committer lists for this table.
    let (engine, url, _tempdir) = setup_table()?;
    let (_, other_url, _other_tempdir) = setup_table()?;
    let engine = engine.as_ref();
    commit_winner(engine, &other_url)?;
    let listing: Listing = Box::new(move |engine, _, version| {
        FileSystemCommitter::new().get_winning_commits(engine, &other_url, version)
    });
    let committer = ConflictingCommitter::new(listing);
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;

    // WHEN: The commit reads the winners.
    let error = txn.commit(engine, &committer).unwrap_err();

    // THEN: The commit fails because the winners belong to another table.
    assert!(
        is_invalid_log_segment(&error, "belong to table"),
        "unexpected error: {error}"
    );
    Ok(())
}

#[test]
fn winners_starting_after_the_conflict_version_are_an_error() -> Result<()> {
    // GIVEN: A transaction that conflicts at version 1, and a committer that lists from version 2.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listing: Listing = Box::new(|engine, table_root, _| {
        FileSystemCommitter::new()
            .get_winning_commits(engine, table_root, 2 /* conflict_version */)
    });
    let committer = ConflictingCommitter::new(listing);
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    commit_winner(engine, &url)?;
    commit_winner(engine, &url)?;

    // WHEN: The commit reads the winners.
    let error = txn.commit(engine, &committer).unwrap_err();

    // THEN: The commit fails because the winners start after the conflict version.
    assert!(
        is_invalid_log_segment(&error, "start at version 2, expected 1"),
        "unexpected error: {error}"
    );
    Ok(())
}

/// Whether `error` is an `InvalidLogSegment` that contains `message`.
fn is_invalid_log_segment(error: &Error, message: &str) -> bool {
    matches!(
        error,
        Error::Kernel(inner) if matches!(
            inner.without_backtrace(),
            KernelError::InvalidLogSegment(text) if text.contains(message)
        )
    )
}

#[test]
fn conflict_at_another_version_than_attempted_is_an_error() -> Result<()> {
    // GIVEN: A transaction on version 0 whose committer reports a conflict at version 5, and a
    // listing that counts its calls.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listings = Arc::new(AtomicUsize::new(0));
    let counter = listings.clone();
    let listing: Listing = Box::new(move |engine, table_root, version| {
        counter.fetch_add(1, Ordering::SeqCst);
        FileSystemCommitter::new().get_winning_commits(engine, table_root, version)
    });
    let committer = ConflictingCommitter::reporting(5 /* reported_version */, listing);
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;

    // WHEN: The transaction commits.
    // THEN: The commit fails, the error names the reported and the attempted version, and no
    // winners are listed.
    assert_result_error_with_message(
        txn.commit(engine, &committer),
        "Committer reported a conflict at version 5, but the commit attempted version 1",
    );
    assert_eq!(listings.load(Ordering::SeqCst), 0);
    Ok(())
}

#[apply(test_all_txn_modes)]
fn conflict_lists_the_winners_in_every_txn_mode(helper: impl TransactionTestHelper) -> Result<()> {
    // GIVEN: A transaction on version 0 whose committer reports a conflict, and a winner at
    // version 1 written before the commit.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let state = helper.new_state(/* store */ None);
    let committer = ConflictingCommitter::new(fs_listing());
    let txn = helper.build_txn(
        latest_snapshot(engine, &url)?.update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        ),
        engine,
    )?;
    assert_eq!(commit_winner(engine, &url)?, 1);

    // WHEN: The transaction commits.
    let conflicted = helper
        .commit(txn, engine, &committer, &state)?
        .unwrap_conflicted();

    // THEN: The view lists the winner at version 1.
    let winners = conflicted.winners();
    assert_eq!((winners.start_version(), winners.end_version()), (1, 1));
    Ok(())
}

/// Sets up a create-table transaction for an empty table, and a winner that writes version 0
/// before the transaction commits. The URL is canonical, so it matches the URLs that the
/// listing returns.
fn create_table_conflict() -> Result<(
    TempDir,
    SyncEngine,
    Transaction<CreateTable>,
    ConflictingCommitter,
)> {
    let tempdir = TempDir::new().map_err(KernelError::from)?;
    let table_path = std::fs::canonicalize(tempdir.path()).map_err(KernelError::from)?;
    let url = Url::from_directory_path(table_path).unwrap();
    let engine = SyncEngine::new();
    let txn = create_table(
        url.as_str(),
        schema_ref! { nullable "id": INTEGER },
        "test",
        true, /* data_change */
    )
    .build(&engine)?;
    create_table(
        url.as_str(),
        schema_ref! { nullable "id": INTEGER },
        "test",
        true, /* data_change */
    )
    .build(&engine)?
    .commit(&engine, &FileSystemCommitter::new())?
    .unwrap_committed();
    Ok((
        tempdir,
        engine,
        txn,
        ConflictingCommitter::new(fs_listing()),
    ))
}

#[test]
fn create_table_conflict_lists_the_version_zero_winner() -> Result<()> {
    // GIVEN: A create-table transaction for an empty path, and a winner that writes version 0
    // before the transaction commits.
    let (_tempdir, engine, txn, committer) = create_table_conflict()?;

    // WHEN: The create-table commit conflicts at version 0.
    let conflicted = txn.commit(&engine, &committer)?.unwrap_conflicted();

    // THEN: The view lists the version 0 winner.
    let winners = conflicted.winners();
    assert_eq!((winners.start_version(), winners.end_version()), (0, 0));
    Ok(())
}
