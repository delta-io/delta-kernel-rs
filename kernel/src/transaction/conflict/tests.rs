use std::backtrace::Backtrace;
use std::io::{self, ErrorKind};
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
#[cfg(feature = "declarative-plans")]
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::engine_data::FilteredEngineData;
#[cfg(feature = "declarative-plans")]
use crate::plans::{PlanExecutorExt as _, RelationRef};
use crate::schema::schema_ref;
#[cfg(feature = "declarative-plans")]
use crate::transaction::WinnerFacts;
use crate::transaction::create_table::create_table;
use crate::transaction::test_utils::{TransactionTestHelper, test_all_txn_modes};
use crate::transaction::{CreateTable, Transaction, UpdateTableOperation};
use crate::unit_test_utils::assert_result_error_with_message;
use crate::{
    Engine, Error, KernelError, KernelResult, KernelResultIterator, Result, Version, WinningCommits,
};

type Listing = Box<dyn Fn(&dyn Engine, &Url, Version) -> Result<WinningCommits> + Send>;
/// Checks the source error of a `ConflictWinnersUnavailable` case.
type ErrorCheck = fn(&KernelError) -> bool;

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
#[cfg_attr(
    feature = "default-engine-base",
    case::object_store(
        || KernelError::from(crate::object_store::Error::Generic {
            store: "test",
            source: "simulated listing error".into(),
        }),
        (|error: &KernelError| matches!(error, KernelError::ObjectStore(_))) as ErrorCheck
    )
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
    let committer = FailFirstCommitter::new(Box::new(ConflictingCommitter {
        listing,
        reported_version,
    }));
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
