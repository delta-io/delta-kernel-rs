use std::backtrace::Backtrace;
use std::io::{self, ErrorKind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rstest::rstest;
use rstest_reuse::apply;
use tempfile::TempDir;
use test_utils::read_actions_from_commit;
use url::Url;

use super::test_utils::{
    copy_small_table, latest_snapshot, write_commit, write_staged_winner, write_txn,
};
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use crate::engine::sync::SyncEngine;
#[cfg(feature = "declarative-plans")]
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::engine_data::FilteredEngineData;
use crate::object_store::path::Path;
#[cfg(feature = "declarative-plans")]
use crate::plans::{PlanExecutorExt as _, RelationRef};
use crate::schema::schema_ref;
use crate::snapshot::SnapshotBuilder;
use crate::snapshot::catalog_managed_tests::{create_log_path, setup_catalog_managed_test};
#[cfg(feature = "declarative-plans")]
use crate::transaction::WinnerFacts;
use crate::transaction::create_table::create_table;
use crate::transaction::test_utils::{TransactionTestHelper, test_all_txn_modes};
use crate::transaction::{CreateTable, Transaction, UpdateTableOperation};
use crate::unit_test_utils::assert_result_error_with_message;
use crate::winning_commits::{WinningCommit, merge_published_and_ratified_commits};
use crate::{
    Engine, Error, KernelError, KernelResult, KernelResultIterator, Result, Snapshot, Version,
    WinningCommits,
};

type Listing = Box<dyn Fn(&dyn Engine, &Url, Version) -> Result<WinningCommits> + Send>;
/// Checks the source error of a `ConflictWinnersUnavailable` case.
type ErrorCheck = fn(&KernelError) -> bool;

/// Reports a conflict without writing the commit, and lists the winners with `listing`. The
/// conflict names the attempted version unless `reported_version` overrides it.
struct ConflictingCommitter {
    reported_version: Option<Version>,
    catalog: bool,
    listing: Listing,
}

impl ConflictingCommitter {
    fn new(listing: Listing) -> Self {
        Self {
            reported_version: None,
            catalog: false,
            listing,
        }
    }

    fn reporting(reported_version: Version, listing: Listing) -> Self {
        Self {
            reported_version: Some(reported_version),
            catalog: false,
            listing,
        }
    }

    fn catalog(listing: Listing) -> Self {
        Self {
            reported_version: None,
            catalog: true,
            listing,
        }
    }

    fn conflict(&self, commit_metadata: &CommitMetadata) -> CommitResponse {
        CommitResponse::Conflict {
            version: self.reported_version.unwrap_or(commit_metadata.version()),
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
        self.catalog
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        Ok(())
    }
}

/// Fails the first commit call with an IO error before anything is written. Later calls, and the
/// winner listing, go to `later`.
struct FailFirstCommitter {
    calls: AtomicUsize,
    later: Box<dyn Committer>,
}

impl FailFirstCommitter {
    fn new(later: Box<dyn Committer>) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            later,
        }
    }

    /// Records a commit call. Returns `true` for the first commit call.
    fn is_first_call(&self) -> bool {
        self.calls.fetch_add(1, Ordering::SeqCst) == 0
    }

    fn simulated_io_error() -> KernelError {
        KernelError::IOError(io::Error::other("simulated commit error"))
    }
}

impl Committer for FailFirstCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        if self.is_first_call() {
            return Err(Self::simulated_io_error());
        }
        self.later.commit(engine, actions, commit_metadata)
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        if self.is_first_call() {
            return Err(Self::simulated_io_error());
        }
        self.later
            .commit_declarative(engine, actions, commit_metadata)
    }

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> Result<WinningCommits> {
        self.later
            .get_winning_commits(engine, table_root, conflict_version)
    }

    fn is_catalog_committer(&self) -> bool {
        self.later.is_catalog_committer()
    }

    fn publish(&self, engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        self.later.publish(engine, publish_metadata)
    }
}

/// Writes each commit through `FileSystemCommitter`. The first call returns an IO error after the
/// write, as when the response to the write is lost.
struct WriteThenFailCommitter {
    calls: AtomicUsize,
}

impl Committer for WriteThenFailCommitter {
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

    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let first_call = self.calls.fetch_add(1, Ordering::SeqCst) == 0;
        let response = FileSystemCommitter::new().commit(engine, actions, commit_metadata)?;
        if first_call {
            return Err(KernelError::IOError(io::Error::other(
                "simulated lost response",
            )));
        }
        Ok(response)
    }
}

/// Sets up the small table of [`copy_small_table`] with a sync engine.
fn setup_table() -> Result<(Arc<dyn Engine>, Url, TempDir)> {
    let (url, tempdir) = copy_small_table()?;
    Ok((Arc::new(SyncEngine::new()), url, tempdir))
}

fn listing_io_error() -> KernelError {
    KernelError::IOError(io::Error::other("simulated listing error"))
}

/// A `TimedOut` IO error with a backtrace, as `From<std::io::Error>` gives with `RUST_BACKTRACE=1`.
fn timed_out_with_backtrace(message: &str) -> KernelError {
    let error = io::Error::new(ErrorKind::TimedOut, message.to_string());
    KernelError::Backtraced {
        source: Box::new(KernelError::IOError(error)),
        backtrace: Box::new(Backtrace::force_capture()),
    }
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

#[cfg(feature = "declarative-plans")]
#[test]
fn winner_facts_plan_describes_the_winner_of_a_real_conflict() -> Result<()> {
    // GIVEN: A transaction on version 0, and a WRITE winner at version 1 written before its commit.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    assert_eq!(commit_winner(engine, &url)?, 1);

    // WHEN: The transaction conflicts and executes the facts plan of the winners.
    let conflicted = txn
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_conflicted();
    let plan = conflicted.winner_facts()?.build()?;
    let facts = SyncPlanExecutor::default().execute_plan_into::<Vec<WinnerFacts>>(plan)?;

    // THEN: One fact describes the winner, with no protocol or metadata action.
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].version, 1);
    assert_eq!(facts[0].operation.as_deref(), Some("WRITE"));
    assert!(facts[0].protocol.is_none());
    assert!(facts[0].metadata.is_none());
    Ok(())
}

/// Any error from the winner listing is wrapped in `ConflictWinnersUnavailable` with its version
/// and source, and the conflicting commit fails. An IO error is not retryable here: the
/// transaction did not commit and gives no view.
#[rstest]
#[case::io_error(
    listing_io_error,
    (|error: &KernelError| matches!(error, KernelError::IOError(_))) as ErrorCheck
)]
#[case::backtraced_io_error(
    || timed_out_with_backtrace("listing"),
    (|error: &KernelError| matches!(error, KernelError::IOError(_))) as ErrorCheck
)]
#[case::cancelled(
    || KernelError::Cancelled,
    (|error: &KernelError| matches!(error, KernelError::Cancelled)) as ErrorCheck
)]
#[case::generic(
    || KernelError::Generic("simulated listing error".to_string()),
    (|error: &KernelError| matches!(
        error,
        KernelError::Generic(message) if message == "simulated listing error"
    )) as ErrorCheck
)]
#[case::unsupported(
    || KernelError::unsupported("no winner discovery"),
    (|error: &KernelError| matches!(error, KernelError::Unsupported(_))) as ErrorCheck
)]
#[case::object_store(
    || KernelError::from(crate::object_store::Error::Generic {
        store: "test",
        source: "simulated listing error".into(),
    }),
    (|error: &KernelError| matches!(error, KernelError::ObjectStore(_))) as ErrorCheck
)]
fn winner_listing_error_is_returned_and_the_commit_fails(
    #[case] listing_error: fn() -> KernelError,
    #[case] is_expected: ErrorCheck,
) -> Result<()> {
    // GIVEN: A committer whose winner listing fails with the case's error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listing: Listing = Box::new(move |_, _, _| Err(listing_error().into()));
    let committer = ConflictingCommitter::new(listing);
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;

    // WHEN: The conflicting commit lists the winners.
    let error = txn.commit(engine, &committer).unwrap_err();

    // THEN: The error names the conflict version and keeps the listing error as its source.
    let is_expected_error = matches!(
        &error,
        Error::Kernel(outer) if matches!(
            outer.without_backtrace(),
            KernelError::ConflictWinnersUnavailable { version: 1, source }
                if matches!(source.as_ref(), Error::Kernel(inner)
                    if is_expected(inner.without_backtrace()))
        )
    );
    assert!(is_expected_error, "unexpected error: {error}");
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
        is_winners_unavailable_with_invalid_log_segment(&error, "belong to table"),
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
        is_winners_unavailable_with_invalid_log_segment(&error, "start at version 2, expected 1"),
        "unexpected error: {error}"
    );
    Ok(())
}

/// Whether `error` is a `ConflictWinnersUnavailable` at version 1 whose source is an
/// `InvalidLogSegment` that contains `message`.
fn is_winners_unavailable_with_invalid_log_segment(error: &Error, message: &str) -> bool {
    let Error::Kernel(outer) = error else {
        return false;
    };
    let KernelError::ConflictWinnersUnavailable { version: 1, source } = outer.without_backtrace()
    else {
        return false;
    };
    matches!(
        source.as_ref(),
        Error::Kernel(inner) if matches!(
            inner.without_backtrace(),
            KernelError::InvalidLogSegment(text) if text.contains(message)
        )
    )
}

/// Whether `error` is a `CommitOutcomeUnknown` at `version`.
fn is_outcome_unknown(error: &Error, version: Version) -> bool {
    matches!(
        error,
        Error::Kernel(outer)
            if matches!(
                outer.without_backtrace(),
                KernelError::CommitOutcomeUnknown { version: v } if *v == version
            )
    )
}

#[test]
fn conflict_at_another_version_than_attempted_is_an_error() -> Result<()> {
    // GIVEN: A transaction on version 0 whose committer reports a conflict at version 5. The
    // winner listing counts its calls.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listing_calls = Arc::new(AtomicUsize::new(0));
    let counted = listing_calls.clone();
    let listing: Listing = Box::new(move |engine, table_root, version| {
        counted.fetch_add(1, Ordering::SeqCst);
        FileSystemCommitter::new().get_winning_commits(engine, table_root, version)
    });
    let committer = ConflictingCommitter::reporting(5 /* reported_version */, listing);
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;

    // WHEN: The transaction commits.
    // THEN: The commit fails, the error names the reported and the attempted version, and the
    // winners are not listed.
    assert_result_error_with_message(
        txn.commit(engine, &committer),
        "Committer reported a conflict at version 5, but the commit attempted version 1",
    );
    assert_eq!(listing_calls.load(Ordering::SeqCst), 0);
    Ok(())
}

// === Retried commit call ===

#[apply(test_all_txn_modes)]
#[case::reports_attempted_version(None)]
#[case::reports_other_version(Some(5))]
fn retried_commit_call_that_conflicts_gives_outcome_unknown_without_listing(
    helper: impl TransactionTestHelper,
    #[case] reported_version: Option<Version>,
) -> Result<()> {
    // GIVEN: A transaction whose first commit call fails with an IO error, and whose committer
    // reports a conflict on the retried commit call. The winner listing counts its calls.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listing_calls = Arc::new(AtomicUsize::new(0));
    let counted = listing_calls.clone();
    let listing: Listing = Box::new(move |engine, table_root, version| {
        counted.fetch_add(1, Ordering::SeqCst);
        FileSystemCommitter::new().get_winning_commits(engine, table_root, version)
    });
    let conflicting = match reported_version {
        Some(version) => ConflictingCommitter::reporting(version, listing),
        None => ConflictingCommitter::new(listing),
    };
    let committer = FailFirstCommitter::new(Box::new(conflicting));
    let state = helper.new_state(/* store */ None);
    let txn = helper.build_txn(
        latest_snapshot(engine, &url)?.update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        ),
        engine,
    )?;
    let retryable = helper
        .commit(txn, engine, &committer, &state)?
        .unwrap_retryable();

    // WHEN: The retried commit call conflicts.
    let error = helper
        .commit(retryable.transaction, engine, &committer, &state)
        .unwrap_err();

    // THEN: The commit returns CommitOutcomeUnknown for the attempted version, and the winners
    // are not listed.
    assert!(
        is_outcome_unknown(&error, 1 /* version */),
        "unexpected error: {error}"
    );
    assert_eq!(listing_calls.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn lost_write_response_then_retry_reports_outcome_unknown_and_the_app_id_shows_the_landed_commit()
-> Result<()> {
    // GIVEN: A transaction that sets app ID "app" to version 7. Its first commit call writes the
    // commit and then fails with an IO error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let committer = WriteThenFailCommitter {
        calls: AtomicUsize::new(0),
    };
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?
        .with_transaction_id("app".to_string(), 7 /* version */);
    let retryable = txn.commit(engine, &committer)?.unwrap_retryable();

    // WHEN: The retried commit call finds the file that the first call wrote.
    let error = retryable
        .transaction
        .commit(engine, &committer)
        .unwrap_err();

    // THEN: The commit returns CommitOutcomeUnknown at version 1. The recovery check reads the
    // app ID version from the latest snapshot and finds the landed commit.
    assert!(
        is_outcome_unknown(&error, 1 /* version */),
        "unexpected error: {error}"
    );
    let snapshot = latest_snapshot(engine, &url)?;
    assert_eq!(
        snapshot.reader().get_app_id_version("app", engine)?,
        Some(7)
    );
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

#[cfg(feature = "declarative-plans")]
#[test]
fn winner_facts_of_a_create_table_conflict_describe_the_version_zero_winner() -> Result<()> {
    // GIVEN: A create-table transaction for an empty path, and a winner that writes version 0
    // before the transaction commits.
    let (_tempdir, engine, txn, committer) = create_table_conflict()?;

    // WHEN: The create-table commit conflicts, and the facts plan of the winners runs.
    let conflicted = txn.commit(&engine, &committer)?.unwrap_conflicted();
    let plan = conflicted.winner_facts()?.build()?;
    let facts = SyncPlanExecutor::default().execute_plan_into::<Vec<WinnerFacts>>(plan)?;

    // THEN: One fact describes the version 0 winner, with its protocol and metadata.
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].version, 0);
    assert!(facts[0].protocol.is_some());
    assert!(facts[0].metadata.is_some());
    Ok(())
}

#[test]
fn retried_commit_call_that_commits_gives_committed() -> Result<()> {
    // GIVEN: A transaction whose first commit call fails with an IO error, and whose committer
    // writes the commit on the retried commit call.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let committer = FailFirstCommitter::new(Box::new(FileSystemCommitter::new()));
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    let retryable = txn.commit(engine, &committer)?.unwrap_retryable();

    // WHEN: The retried commit call commits.
    let committed = retryable
        .transaction
        .commit(engine, &committer)?
        .unwrap_committed();

    // THEN: The transaction commits at the version that it attempted.
    assert_eq!(committed.commit_version(), 1);
    Ok(())
}

// === into_snapshot ===

/// Writes a winning commit at `version` that sets `key` to `value` in the table configuration.
/// The commit keeps the protocol and the other metadata of version 0.
fn write_winner_with_configuration(url: &Url, version: Version, key: &str, value: &str) {
    let log_dir = url.to_file_path().unwrap().join("_delta_log");
    let protocol = read_actions_from_commit(url, 0 /* version */, "protocol").unwrap();
    let mut metadata = read_actions_from_commit(url, 0 /* version */, "metaData").unwrap();
    metadata[0]["configuration"][key] = serde_json::Value::String(value.to_string());
    let actions = [
        serde_json::json!({
            "commitInfo": {"timestamp": 1700000000000i64, "operation": "SET TBLPROPERTIES"}
        }),
        serde_json::json!({"protocol": protocol[0]}),
        serde_json::json!({"metaData": metadata[0]}),
    ];
    write_commit(&log_dir, version, &actions).unwrap();
}

#[test]
fn into_snapshot_is_at_the_last_winner_and_sees_its_configuration() -> Result<()> {
    // GIVEN: A transaction on version 0, and a winner at version 1 that sets a table property.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    write_winner_with_configuration(&url, 1 /* version */, "custom.marker", "winner");
    let view = txn
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_conflicted();

    // WHEN: The engine builds the snapshot at the last winner.
    let snapshot = view.into_snapshot(engine)?;

    // THEN: The snapshot is at version 1, and it sees the winner's table property.
    assert_eq!(snapshot.version(), 1);
    let configuration = snapshot.table_configuration().metadata().configuration();
    assert_eq!(
        configuration.get("custom.marker").map(String::as_str),
        Some("winner")
    );
    Ok(())
}

#[test]
fn transaction_built_from_into_snapshot_commits_after_the_last_winner() -> Result<()> {
    // GIVEN: Winners at versions 1 and 2 land after the transaction read version 0.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    write_winner_with_configuration(&url, 1 /* version */, "custom.marker", "winner");
    assert_eq!(commit_winner(engine, &url)?, 2);
    let view = txn
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_conflicted();

    // WHEN: The engine builds the snapshot and commits a transaction built from it.
    let snapshot = view.into_snapshot(engine)?;
    assert_eq!(snapshot.version(), 2);
    let committed = snapshot
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .build(engine)?
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_committed();

    // THEN: The commit lands after the last winner.
    assert_eq!(committed.commit_version(), 3);
    Ok(())
}

#[test]
fn into_snapshot_stops_at_the_last_listed_winner() -> Result<()> {
    // GIVEN: Winners at versions 1 and 2 exist, but the committer lists only version 1.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listing: Listing = Box::new(|engine, table_root, version| {
        let listed = FileSystemCommitter::new().get_winning_commits(engine, table_root, version)?;
        let first: Vec<_> = listed.into_iter().take(1).collect();
        Ok(WinningCommits::try_new(
            table_root, version, version, first,
        )?)
    });
    let committer = ConflictingCommitter::new(listing);
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    assert_eq!(commit_winner(engine, &url)?, 1);
    assert_eq!(commit_winner(engine, &url)?, 2);
    let view = txn.commit(engine, &committer)?.unwrap_conflicted();

    // WHEN: The engine builds the snapshot and commits a transaction built from it.
    let snapshot = view.into_snapshot(engine)?;

    // THEN: The snapshot stops at version 1, so the next commit targets version 2, which exists.
    assert_eq!(snapshot.version(), 1);
    let next = snapshot
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .build(engine)?;
    let next_view = next
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_conflicted();
    assert_eq!(next_view.winners().start_version(), 2);
    Ok(())
}

#[tokio::test]
async fn catalog_managed_into_snapshot_is_at_the_last_staged_winner() -> Result<()> {
    // GIVEN: A catalog-managed table at version 0, and a staged winner at version 1 that the
    // catalog ratifies.
    let (engine, store, table_root) = setup_catalog_managed_test().await;
    let base = SnapshotBuilder::new_for(&table_root)
        .with_max_catalog_version(0)
        .build(engine.as_ref())?;
    let staged = ::test_utils::add_staged_commit(
        &table_root,
        store.as_ref(),
        1, /* version */
        "{}".to_string(),
    )
    .await
    .expect("the staged winner is written");
    let winner = create_log_path(&table_root, staged);
    let listing: Listing = Box::new(move |_, root, version| {
        merge_published_and_ratified_commits(
            root,
            version,
            &[],
            std::slice::from_ref(&winner),
            version,
        )
    });
    let txn = base
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .build(engine.as_ref())?;

    // WHEN: The transaction conflicts with the staged winner, and the view builds the snapshot.
    let view = txn
        .commit(engine.as_ref(), &ConflictingCommitter::catalog(listing))?
        .unwrap_conflicted();
    let snapshot = view.into_snapshot(engine.as_ref())?;

    // THEN: The snapshot is at version 1, and the next attempt targets version 2.
    assert_eq!(snapshot.version(), 1);
    let next = snapshot
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .build(engine.as_ref())?;
    assert_eq!(next.get_commit_version(), 2);
    Ok(())
}

#[tokio::test]
async fn catalog_managed_into_snapshot_is_at_the_last_published_winner() -> Result<()> {
    // GIVEN: A catalog-managed table at version 0, and a published winner at version 1.
    let (engine, store, table_root) = setup_catalog_managed_test().await;
    let base = SnapshotBuilder::new_for(&table_root)
        .with_max_catalog_version(0)
        .build(engine.as_ref())?;
    ::test_utils::add_commit(
        &table_root,
        store.as_ref(),
        1, /* version */
        "{}".to_string(),
    )
    .await
    .expect("the published winner is written");
    let committer = ConflictingCommitter::catalog(fs_listing());
    let txn = base
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .build(engine.as_ref())?;

    // WHEN: The transaction conflicts with the published winner, and the view builds the snapshot.
    let view = txn.commit(engine.as_ref(), &committer)?.unwrap_conflicted();
    let snapshot = view.into_snapshot(engine.as_ref())?;

    // THEN: The snapshot is at version 1 and stays catalog-managed.
    assert_eq!(snapshot.version(), 1);
    assert!(snapshot.table_configuration().is_catalog_managed());
    Ok(())
}

/// A staged commit body with an in-commit timestamp, which catalog-managed reads require.
fn ict_body(version: Version) -> String {
    format!(
        r#"{{"commitInfo":{{"inCommitTimestamp":{version},"timestamp":{version},"operation":"WRITE"}}}}"#
    )
}

#[tokio::test]
async fn catalog_managed_read_with_staged_tail_snapshots_at_the_last_staged_winner() -> Result<()> {
    // GIVEN: A catalog-managed read snapshot at version 1 with its own unpublished staged commit,
    // and a staged winner at version 2 that the catalog ratifies.
    let (engine, store, table_root) = setup_catalog_managed_test().await;
    let own = ::test_utils::add_staged_commit(
        &table_root,
        store.as_ref(),
        1, /* version */
        ict_body(1 /* version */),
    )
    .await
    .expect("the read snapshot's staged commit is written");
    let base = SnapshotBuilder::new_for(&table_root)
        .with_max_catalog_version(1)
        .with_log_tail(vec![create_log_path(&table_root, own)])
        .build(engine.as_ref())?;
    let staged = ::test_utils::add_staged_commit(
        &table_root,
        store.as_ref(),
        2, /* version */
        ict_body(2 /* version */),
    )
    .await
    .expect("the staged winner is written");
    let winner = create_log_path(&table_root, staged);
    let listing: Listing = Box::new(move |_, root, version| {
        merge_published_and_ratified_commits(
            root,
            version,
            &[],
            std::slice::from_ref(&winner),
            2, /* max_catalog_version */
        )
    });
    let txn = base
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .build(engine.as_ref())?;

    // WHEN: The transaction conflicts with the staged winner, and the view builds the snapshot.
    let view = txn
        .commit(engine.as_ref(), &ConflictingCommitter::catalog(listing))?
        .unwrap_conflicted();
    let snapshot = view.into_snapshot(engine.as_ref())?;

    // THEN: The snapshot is at version 2 and stays catalog-managed.
    assert_eq!(snapshot.version(), 2);
    assert!(snapshot.table_configuration().is_catalog_managed());
    Ok(())
}

#[rstest]
#[case::staged_winner(false)]
#[case::published_then_staged_winner(true)]
fn into_snapshot_with_a_staged_winner_on_a_path_based_read_is_an_error(
    #[case] with_published_winner: bool,
) -> Result<()> {
    // GIVEN: A path-based transaction on version 0, optionally a published winner at version 1,
    // and a staged winner after it.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let staged_version: Version = if with_published_winner { 2 } else { 1 };
    let staged = write_staged_winner(&url, staged_version)?;
    let listing: Listing = Box::new(move |engine, root, version| {
        let published = if with_published_winner {
            FileSystemCommitter::new()
                .get_winning_commits(engine, root, version)?
                .commits()
                .to_vec()
        } else {
            vec![]
        };
        merge_published_and_ratified_commits(
            root,
            version,
            &published,
            std::slice::from_ref(&staged),
            staged_version,
        )
    });
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    if with_published_winner {
        assert_eq!(commit_winner(engine, &url)?, 1);
    }
    let view = txn
        .commit(engine, &ConflictingCommitter::new(listing))?
        .unwrap_conflicted();

    // WHEN: The view builds the snapshot at the staged winner.
    // THEN: The build fails, because a path-based snapshot cannot hold a staged winner.
    assert_result_error_with_message(
        view.into_snapshot(engine),
        "A staged winner needs a catalog-managed snapshot",
    );
    Ok(())
}

#[tokio::test]
async fn catalog_managed_read_with_published_then_staged_winner_snapshots_at_the_staged_winner()
-> Result<()> {
    // GIVEN: A catalog-managed read snapshot at version 1 with its own staged commit, a published
    // winner at version 2, and a staged winner at version 3 that the catalog ratifies.
    let (engine, store, table_root) = setup_catalog_managed_test().await;
    let own = ::test_utils::add_staged_commit(
        &table_root,
        store.as_ref(),
        1, /* version */
        ict_body(1 /* version */),
    )
    .await
    .expect("the read snapshot's staged commit is written");
    let base = SnapshotBuilder::new_for(&table_root)
        .with_max_catalog_version(1)
        .with_log_tail(vec![create_log_path(&table_root, own)])
        .build(engine.as_ref())?;
    ::test_utils::add_commit(
        &table_root,
        store.as_ref(),
        2, /* version */
        ict_body(2 /* version */),
    )
    .await
    .expect("the published winner is written");
    let published_path = Path::from(format!("_delta_log/{:020}.json", 2));
    let published = vec![WinningCommit::new(create_log_path(
        &table_root,
        published_path,
    ))];
    let staged = ::test_utils::add_staged_commit(
        &table_root,
        store.as_ref(),
        3, /* version */
        ict_body(3 /* version */),
    )
    .await
    .expect("the staged winner is written");
    let winner = create_log_path(&table_root, staged);
    let listing: Listing = Box::new(move |_, root, version| {
        merge_published_and_ratified_commits(
            root,
            version,
            &published,
            std::slice::from_ref(&winner),
            3, /* max_catalog_version */
        )
    });
    let txn = base
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .build(engine.as_ref())?;

    // WHEN: The transaction conflicts with the winners, and the view builds the snapshot.
    let view = txn
        .commit(engine.as_ref(), &ConflictingCommitter::catalog(listing))?
        .unwrap_conflicted();
    let snapshot = view.into_snapshot(engine.as_ref())?;

    // THEN: The snapshot is at version 3 and stays catalog-managed.
    assert_eq!(snapshot.version(), 3);
    assert!(snapshot.table_configuration().is_catalog_managed());
    Ok(())
}

/// Writes a winning commit at `version` that upgrades a path-based table to catalog-managed,
/// with in-commit timestamps enabled. The commit keeps the other metadata of version 0.
fn write_catalog_managed_upgrade_winner(url: &Url, version: Version) {
    let log_dir = url.to_file_path().unwrap().join("_delta_log");
    let mut metadata = read_actions_from_commit(url, 0 /* version */, "metaData").unwrap();
    let configuration = &mut metadata[0]["configuration"];
    configuration["delta.enableInCommitTimestamps"] = "true".into();
    configuration["delta.inCommitTimestampEnablementVersion"] = "1".into();
    configuration["delta.inCommitTimestampEnablementTimestamp"] = "1700000000000".into();
    let actions = [
        serde_json::json!({
            "commitInfo": {"timestamp": 1700000000000i64, "operation": "UPGRADE PROTOCOL"}
        }),
        serde_json::json!({"protocol": {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["catalogManaged"],
            "writerFeatures": ["catalogManaged", "inCommitTimestamp"],
        }}),
        serde_json::json!({"metaData": metadata[0]}),
    ];
    write_commit(&log_dir, version, &actions).unwrap();
}

#[test]
fn into_snapshot_after_a_catalog_managed_upgrade_winner_is_not_built_as_latest() -> Result<()> {
    // GIVEN: A path-based transaction on version 0, and a published winner at version 1 that
    // upgrades the table to catalog-managed.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    write_catalog_managed_upgrade_winner(&url, 1 /* version */);
    let view = txn
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_conflicted();

    // WHEN: The view builds the snapshot at the upgrade winner.
    let snapshot = view.into_snapshot(engine)?;

    // THEN: The snapshot is at version 1 and is catalog-managed, and Kernel set no catalog bound.
    assert_eq!(snapshot.version(), 1);
    assert!(snapshot.table_configuration().is_catalog_managed());
    assert!(!snapshot.is_built_as_latest());
    Ok(())
}

#[test]
fn into_snapshot_reads_a_checkpoint_inside_the_winner_range() -> Result<()> {
    // GIVEN: A transaction on version 0, winners at versions 1 to 3, and a checkpoint at version 2.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?)?;
    assert_eq!(commit_winner(engine, &url)?, 1);
    assert_eq!(commit_winner(engine, &url)?, 2);
    Snapshot::builder_for(url.clone())
        .at_version(2)
        .build(engine)?
        .checkpoint(engine, /* spec */ None)?;
    assert_eq!(commit_winner(engine, &url)?, 3);
    let view = txn
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_conflicted();

    // WHEN: The view builds the snapshot at the last winner.
    let snapshot = view.into_snapshot(engine)?;

    // THEN: The snapshot is at version 3 and reads the checkpoint at version 2.
    assert_eq!(snapshot.version(), 3);
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(2));
    Ok(())
}
