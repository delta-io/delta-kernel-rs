use std::sync::Arc;

use rstest::rstest;
use tempfile::TempDir;
use url::Url;

use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata, WinningCommits,
};
use crate::engine::sync::SyncEngine;
use crate::engine_data::FilteredEngineData;
use crate::path::ParsedLogPath;
use crate::transaction::{CommitResult, Transaction, UpdateTableOperation};
use crate::unit_test_utils::copy_test_table;
use crate::{
    Engine, Error, KernelError, KernelResult, KernelResultIterator, Result, Snapshot, SnapshotRef,
    Version,
};

type Listing = Box<dyn Fn(&dyn Engine, &Url, Version) -> Result<WinningCommits> + Send>;

/// How a [`TestCommitter`] answers `commit`.
pub(super) enum CommitAnswer {
    /// Reports a conflict at the attempted version, without writing the commit.
    Conflict,
}

/// Answers `commit` as `answer`, and lists the winners with `listing`.
pub(super) struct TestCommitter {
    answer: CommitAnswer,
    listing: Listing,
}

impl TestCommitter {
    pub(super) fn new(answer: CommitAnswer, listing: Listing) -> Self {
        Self { answer, listing }
    }
}

impl Committer for TestCommitter {
    fn commit(
        &self,
        _engine: &dyn Engine,
        _actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        match self.answer {
            CommitAnswer::Conflict => Ok(CommitResponse::Conflict {
                version: commit_metadata.version(),
            }),
        }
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

/// Fails every listing with the unsupported error of a committer without winner discovery.
pub(super) fn unlisted() -> Listing {
    Box::new(|_, _, _| Err(KernelError::unsupported("no winner discovery").into()))
}

/// Copies a small path-based table without deletion vectors. The table is at version 0.
fn setup_table() -> Result<(Arc<dyn Engine>, Url, TempDir)> {
    let (url, tempdir) = copy_test_table("table-without-dv-small")?;
    Ok((Arc::new(SyncEngine::new()), url, tempdir))
}

pub(super) fn latest_snapshot(engine: &dyn Engine, url: &Url) -> Result<SnapshotRef> {
    Snapshot::builder_for(url.clone()).build(engine)
}

fn listing_io_error() -> KernelError {
    KernelError::IOError(std::io::Error::other("simulated listing error"))
}

/// A `TimedOut` IO error with a backtrace, as `From<std::io::Error>` gives with `RUST_BACKTRACE=1`.
fn timed_out_with_backtrace(message: &str) -> KernelError {
    let error = std::io::Error::new(std::io::ErrorKind::TimedOut, message.to_string());
    KernelError::Backtraced {
        source: Box::new(KernelError::IOError(error)),
        backtrace: Box::new(std::backtrace::Backtrace::force_capture()),
    }
}

pub(super) fn write_txn(
    engine: &dyn Engine,
    snapshot: &SnapshotRef,
    committer: Box<dyn Committer>,
) -> Result<Transaction> {
    snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(engine, committer)
}

/// Commits an empty write on the latest version of the table and returns its version.
fn commit_winner(engine: &dyn Engine, url: &Url) -> Result<Version> {
    let snapshot = latest_snapshot(engine, url)?;
    let committed = write_txn(engine, &snapshot, Box::new(FileSystemCommitter::new()))?
        .commit(engine)?
        .unwrap_committed();
    Ok(committed.commit_version())
}

// === Conflict view from commit ===

#[test]
fn conflict_view_lists_the_winners_after_a_real_conflict() -> Result<()> {
    // GIVEN: A transaction on version 0, and winners at versions 1 and 2 written before its commit.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    assert_eq!(commit_winner(engine, &url)?, 1);
    assert_eq!(commit_winner(engine, &url)?, 2);

    // WHEN: The transaction commits and conflicts with the first winner.
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    assert_eq!(conflicted.conflict_version(), 1);

    // THEN: The view lists both winners, from version 1 to version 2.
    let winners = conflicted.winners().ok_or_else(|| {
        KernelError::internal_error("expected winners from the filesystem committer")
    })?;

    assert_eq!((winners.start_version(), winners.end_version()), (1, 2));
    let commits: Vec<_> = winners
        .commits()
        .iter()
        .map(|winner| {
            let parsed: ParsedLogPath = winner.log_path.clone().into();
            (winner.version, parsed.location.location)
        })
        .collect();
    let expected: Vec<_> = (1..=2)
        .map(|version| (version, url.join(&format!("_delta_log/{version:020}.json"))))
        .map(|(version, location)| (version, location.unwrap()))
        .collect();
    assert_eq!(commits, expected);
    Ok(())
}

#[test]
fn conflict_view_has_no_winners_when_committer_cannot_list() -> Result<()> {
    // GIVEN: A transaction whose committer reports a conflict but cannot list the winners.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(TestCommitter::new(CommitAnswer::Conflict, unlisted())),
    )?;

    // WHEN: The transaction commits.
    let conflicted = txn.commit(engine)?.unwrap_conflicted();

    // THEN: The view reports the conflict version and no winners.
    assert_eq!(conflicted.conflict_version(), 1);
    assert!(conflicted.winners().is_none());
    Ok(())
}

/// An IO error from the winner listing makes the commit retryable with the same kind. Other
/// listing errors are returned unchanged.
#[rstest]
#[case::io_error(listing_io_error, Ok((std::io::ErrorKind::Other, "simulated listing error")))]
#[case::backtraced_io_error(
    || timed_out_with_backtrace("listing"),
    Ok((std::io::ErrorKind::TimedOut, "listing"))
)]
#[case::cancelled(
    || KernelError::Cancelled,
    Err((|error: &KernelError| matches!(error, KernelError::Cancelled)) as ErrorCheck)
)]
#[case::generic(
    || KernelError::Generic("simulated listing error".to_string()),
    Err((|error: &KernelError| matches!(
        error,
        KernelError::Generic(message) if message == "simulated listing error"
    )) as ErrorCheck)
)]
fn winner_listing_error_is_retryable_for_io_and_returned_otherwise(
    #[case] listing_error: fn() -> KernelError,
    #[case] expected: KernelResult<(std::io::ErrorKind, &str), ErrorCheck>,
) -> Result<()> {
    // GIVEN: A committer whose winner listing fails with the case's error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listing: Listing = Box::new(move |_, _, _| Err(listing_error().into()));
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(TestCommitter::new(CommitAnswer::Conflict, listing)),
    )?;

    // WHEN: The commit lists the winners.
    let result = txn.commit(engine);

    // THEN: An IO error is retryable, and other errors are returned as errors.
    match expected {
        Ok((kind, message)) => {
            let CommitResult::Retryable(retryable) = result? else {
                return Err(KernelError::internal_error("expected a retryable commit").into());
            };
            let KernelError::IOError(error) = retryable.error.without_backtrace() else {
                return Err(KernelError::internal_error(format!(
                    "expected an IO error: {}",
                    retryable.error
                ))
                .into());
            };
            assert_eq!(error.kind(), kind);
            assert!(error.to_string().contains(message), "{error}");
        }
        Err(is_expected) => {
            let error = result.unwrap_err();
            let is_expected_error = matches!(
                &error,
                Error::Kernel(source) if is_expected(source.without_backtrace())
            );
            assert!(is_expected_error, "unexpected error: {error}");
        }
    }
    Ok(())
}

/// An object store error from the winner listing makes the commit retryable.
#[cfg(feature = "default-engine-base")]
#[test]
fn winner_listing_object_store_error_is_retryable() -> Result<()> {
    // GIVEN: A committer whose winner listing fails with an object store error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listing: Listing = Box::new(move |_, _, _| {
        Err(KernelError::from(crate::object_store::Error::Generic {
            store: "test",
            source: "simulated listing error".into(),
        })
        .into())
    });
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(TestCommitter::new(CommitAnswer::Conflict, listing)),
    )?;

    // WHEN: The commit lists the winners.
    let result = txn.commit(engine)?;

    // THEN: The commit is retryable with the object store error.
    let CommitResult::Retryable(retryable) = result else {
        return Err(KernelError::internal_error("expected a retryable commit").into());
    };
    assert!(
        matches!(
            retryable.error.without_backtrace(),
            KernelError::ObjectStore(_)
        ),
        "unexpected error: {}",
        retryable.error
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
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(TestCommitter::new(CommitAnswer::Conflict, listing)),
    )?;

    // WHEN: The commit reads the winners.
    let error = txn.commit(engine).unwrap_err();

    // THEN: The commit fails because the winners belong to another table.
    assert!(
        error.to_string().contains("belongs to table"),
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
        FileSystemCommitter::new().get_winning_commits(engine, table_root, 2)
    });
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(TestCommitter::new(CommitAnswer::Conflict, listing)),
    )?;
    commit_winner(engine, &url)?;
    commit_winner(engine, &url)?;

    // WHEN: The commit reads the winners.
    let error = txn.commit(engine).unwrap_err();

    // THEN: The commit fails because the winners start after the conflict version.
    assert!(
        error
            .to_string()
            .contains("starts at version 2, expected 1"),
        "unexpected error: {error}"
    );
    Ok(())
}

type ErrorCheck = fn(&KernelError) -> bool;
