use std::collections::HashMap;
use std::sync::Arc;

use rstest::rstest;
use tempfile::TempDir;
use url::Url;

use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use crate::arrow::array::StringArray;
#[cfg(feature = "declarative-plans")]
use crate::arrow::array::{ArrayRef, RecordBatch};
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata, WinningCommits,
};
use crate::engine::CancellableEngine;
#[cfg(feature = "declarative-plans")]
use crate::engine::arrow_conversion::TryFromArrow;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::SyncEngine;
#[cfg(feature = "declarative-plans")]
use crate::engine::sync::plan::ScopedSyncPlanExecutor;
use crate::engine_data::FilteredEngineData;
use crate::path::ParsedLogPath;
#[cfg(feature = "declarative-plans")]
use crate::plans::RelationRef;
#[cfg(feature = "declarative-plans")]
use crate::schema::StructType;
#[cfg(feature = "declarative-plans")]
use crate::transaction::Declarative;
#[cfg(feature = "declarative-plans")]
use crate::transaction::UpdateTable;
use crate::transaction::create_table::create_table;
#[cfg(feature = "declarative-plans")]
use crate::transaction::test_utils::{TransactionTestHelper, add_dummy_file, dummy_add_file};
use crate::transaction::{CommitResult, Transaction, UpdateTableOperation};
use crate::unit_test_utils::{TestCancellationToken, copy_test_table, nullable_add_files};
use crate::{
    Engine, Error, KernelError, KernelResult, KernelResultIterator, Result, Snapshot, SnapshotRef,
    Version,
};

type Listing = Box<dyn Fn(&dyn Engine, &Url, Version) -> Result<WinningCommits> + Send>;

/// How a [`TestCommitter`] answers `commit`.
pub(super) enum CommitAnswer {
    /// Reports a conflict at the attempted version, without writing the commit.
    Conflict,
    /// Writes the commit, then reports an IO error.
    WriteThenFail,
    /// Writes the commit, then reports a conflict at the attempted version plus `offset`.
    WriteThenConflict { offset: Version },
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

    /// Answers a commit at `attempted`. The `WriteThen*` answers call `write` first.
    fn answer(
        &self,
        attempted: Version,
        write: impl FnOnce() -> KernelResult<CommitResponse>,
    ) -> KernelResult<CommitResponse> {
        match self.answer {
            CommitAnswer::Conflict => Ok(CommitResponse::Conflict { version: attempted }),
            CommitAnswer::WriteThenFail => match write()? {
                CommitResponse::Committed { .. } => Err(KernelError::IOError(
                    std::io::Error::other("simulated error after the write"),
                )),
                response => Ok(response),
            },
            CommitAnswer::WriteThenConflict { offset } => {
                write()?;
                Ok(CommitResponse::Conflict {
                    version: attempted + offset,
                })
            }
        }
    }
}

impl Committer for TestCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let attempted = commit_metadata.version();
        self.answer(attempted, || {
            FileSystemCommitter::new().commit(engine, actions, commit_metadata)
        })
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        executor: &dyn crate::plans::ScopedPlanExecutor,
        actions: Box<dyn Iterator<Item = crate::plans::RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let attempted = commit_metadata.version();
        self.answer(attempted, || {
            FileSystemCommitter::new().commit_declarative(executor, actions, commit_metadata)
        })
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

/// Lists the winners with a [`FileSystemCommitter`].
fn filesystem_listing() -> Listing {
    Box::new(|engine, table_root, version| {
        FileSystemCommitter::new().get_winning_commits(engine, table_root, version)
    })
}

/// Fails every listing with the unsupported error of a committer without winner discovery.
pub(super) fn unlisted() -> Listing {
    Box::new(|_, _, _| Err(KernelError::unsupported("no winner discovery").into()))
}

/// Lists the winners with a [`FileSystemCommitter`], except that the first `failures` listings
/// fail. The first failure is `error` if given, and later failures are unsupported.
fn failing_listing(failures: usize, error: Option<KernelError>) -> Listing {
    let failures = std::cell::Cell::new(failures);
    let error = std::cell::Cell::new(error);
    Box::new(move |engine, table_root, version| {
        if let Some(remaining) = failures.get().checked_sub(1) {
            failures.set(remaining);
            let error = error
                .take()
                .unwrap_or_else(|| KernelError::unsupported("no winner discovery"));
            return Err(error.into());
        }
        FileSystemCommitter::new().get_winning_commits(engine, table_root, version)
    })
}

/// Lists the winners with a [`FileSystemCommitter`], then cancels `token`, so the landed check
/// reads through a cancelled engine.
fn cancel_after_listing(token: Arc<TestCancellationToken>) -> Listing {
    Box::new(move |engine, table_root, version| {
        let winners =
            FileSystemCommitter::new().get_winning_commits(engine, table_root, version)?;
        token.cancel();
        Ok(winners)
    })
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

/// Writes one raw commit file for each entry of `winners`, from version 1, with one action per
/// line. `OWN` in an action is replaced with `txn_id`.
pub(super) fn write_raw_winners(url: &Url, winners: &[Vec<&str>], txn_id: &str) {
    let log_dir = url.to_file_path().unwrap().join("_delta_log");
    for (version, actions) in (1u64..).zip(winners) {
        let body = actions.join("\n").replace("OWN", txn_id);
        std::fs::write(log_dir.join(format!("{version:020}.json")), body).unwrap();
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

#[test]
fn winner_facts_describes_the_winner_of_a_real_conflict() -> Result<()> {
    // GIVEN: A transaction on version 0, and a WRITE winner at version 1 written before its commit.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    assert_eq!(commit_winner(engine, &url)?, 1);

    // WHEN: The transaction conflicts and reads the facts of the winners.
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    let facts = conflicted.winner_facts(engine)?;

    // THEN: One fact describes the winner, with no protocol or metadata action.
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].version, 1);
    assert_eq!(facts[0].operation.as_deref(), Some("WRITE"));
    assert!(facts[0].protocol.is_none());
    assert!(facts[0].metadata.is_none());
    Ok(())
}

#[test]
fn winner_facts_without_winners_is_unsupported() -> Result<()> {
    // GIVEN: A conflict from a committer that cannot list the winners.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(TestCommitter::new(CommitAnswer::Conflict, unlisted())),
    )?;
    let conflicted = txn.commit(engine)?.unwrap_conflicted();

    // WHEN: The engine reads the facts of the winners.
    let error = conflicted.winner_facts(engine).unwrap_err();

    // THEN: The read is unsupported, because there are no winners to read.
    assert!(
        matches!(error.without_backtrace(), KernelError::Unsupported(_)),
        "unexpected error: {error}"
    );
    Ok(())
}

/// An IO error from the winner listing makes the commit retryable with the same kind. Other
/// listing errors give `CommitOutcomeUnknown` with the original error as its source.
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
            let is_outcome_unknown = matches!(
                &error,
                Error::Kernel(KernelError::CommitOutcomeUnknown { source, .. })
                    if matches!(
                        source.as_ref(),
                        Error::Kernel(source) if is_expected(source.without_backtrace())
                    )
            );
            assert!(is_outcome_unknown, "unexpected error: {error}");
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

/// Delegates every handler to `inner`, except that JSON reads fail with an object store error.
#[cfg(feature = "default-engine-base")]
struct FailingJsonReads(Arc<dyn Engine>);

#[cfg(feature = "default-engine-base")]
impl Engine for FailingJsonReads {
    fn evaluation_handler(&self) -> Arc<dyn crate::EvaluationHandler> {
        self.0.evaluation_handler()
    }

    fn storage_handler(&self) -> Arc<dyn crate::StorageHandler> {
        self.0.storage_handler()
    }

    fn json_handler(&self) -> Arc<dyn crate::JsonHandler> {
        Arc::new(FailingJsonReadHandler(self.0.json_handler()))
    }

    fn parquet_handler(&self) -> Arc<dyn crate::ParquetHandler> {
        self.0.parquet_handler()
    }
}

#[cfg(feature = "default-engine-base")]
struct FailingJsonReadHandler(Arc<dyn crate::JsonHandler>);

#[cfg(feature = "default-engine-base")]
impl crate::JsonHandler for FailingJsonReadHandler {
    fn parse_json(
        &self,
        json_strings: Box<dyn crate::EngineData>,
        output_schema: crate::SchemaRef,
    ) -> KernelResult<Box<dyn crate::EngineData>> {
        self.0.parse_json(json_strings, output_schema)
    }

    fn read_json_files(
        &self,
        _files: &[crate::FileMeta],
        _physical_schema: crate::SchemaRef,
        _predicate: Option<crate::PredicateRef>,
    ) -> KernelResult<crate::FileDataReadResultIterator> {
        Err(crate::object_store::Error::Generic {
            store: "test",
            source: "simulated read error".into(),
        }
        .into())
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<crate::FileSize> {
        self.0.write_json_file(path, data, overwrite)
    }
}

/// An object store error from the landed check makes the commit retryable.
#[cfg(feature = "default-engine-base")]
#[test]
fn landed_check_object_store_error_is_retryable() -> Result<()> {
    // GIVEN: A transaction that conflicts with the winner at version 1. Its engine fails every
    // JSON read with an object store error, so the landed check fails.
    let (plain, url, _tempdir) = setup_table()?;
    let listing: Listing = Box::new(|engine, table_root, version| {
        FileSystemCommitter::new().get_winning_commits(engine, table_root, version)
    });
    let txn = write_txn(
        plain.as_ref(),
        &latest_snapshot(plain.as_ref(), &url)?,
        Box::new(TestCommitter::new(CommitAnswer::Conflict, listing)),
    )?;
    assert_eq!(commit_winner(plain.as_ref(), &url)?, 1);
    let engine = FailingJsonReads(plain);

    // WHEN: The commit lists the winners and reads the first winner for the landed check.
    let result = txn.commit(&engine)?;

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

// === Landed attempts ===

const OTHER_TXN: &str = r#"{"commitInfo":{"txnId":"other"}}"#;
const OWN_TXN: &str = r#"{"commitInfo":{"txnId":"OWN"}}"#;

type ErrorCheck = fn(&KernelError) -> bool;

#[rstest]
#[case::own_txn_id_in_two_rows(vec![vec![OWN_TXN, OWN_TXN]], Ok(true))]
#[case::unreadable_winner(
    vec![vec!["{not json"]],
    Err((|error: &KernelError| error.to_string().contains("Json error")) as ErrorCheck)
)]
#[case::other_txn_ids(
    vec![vec![OTHER_TXN, r#"{"commitInfo":{"txnId":"third"}}"#]],
    Ok(false)
)]
#[case::no_txn_id(
    vec![vec![r#"{"txn":{"appId":"app","version":1}}"#, r#"{"commitInfo":{}}"#]],
    Ok(false)
)]
#[case::own_and_other_txn_id_in_one_winner(
    vec![vec![OTHER_TXN, OWN_TXN]],
    Err((|error: &KernelError| matches!(
        error,
        KernelError::InvalidTransactionState(message) if message.contains("and another txnId")
    )) as ErrorCheck)
)]
fn find_landed_winner_matches_the_txn_id_of_the_first_winner(
    #[case] winners: Vec<Vec<&str>>,
    #[case] expected: KernelResult<bool, ErrorCheck>,
) -> Result<()> {
    // GIVEN: Raw winners from version 1, where OWN stands for this transaction's txnId.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    write_raw_winners(&url, &winners, "OWN");
    let winners = FileSystemCommitter::new().get_winning_commits(engine, &url, 1)?;

    // WHEN: The landed check reads the txnId of the first winner.
    let landed = super::find_landed_winner(engine, &winners, "OWN");

    // THEN: The first winner is landed only when its txnIds are this transaction's.
    match expected {
        Ok(is_landed) => assert_eq!(landed?.is_some(), is_landed),
        Err(is_expected) => {
            let error = landed.unwrap_err();
            assert!(is_expected(&error), "unexpected error: {error}");
        }
    }
    Ok(())
}

#[rstest]
#[case::lost_response(
    Box::new(TestCommitter::new(CommitAnswer::WriteThenFail, filesystem_listing())),
    None,
    Some("after the write"),
    true
)]
#[case::storage_retry(
    Box::new(TestCommitter::new(
        CommitAnswer::WriteThenConflict { offset: 0 },
        filesystem_listing(),
    )),
    None,
    None,
    true
)]
#[case::reported_later_version(
    Box::new(TestCommitter::new(
        CommitAnswer::WriteThenConflict { offset: 1 },
        filesystem_listing(),
    )),
    None,
    None,
    true
)]
#[case::listing_io_error(
    Box::new(TestCommitter::new(
        CommitAnswer::WriteThenConflict { offset: 0 },
        failing_listing(1, Some(listing_io_error())),
    )),
    None,
    Some("simulated listing error"),
    true
)]
#[case::foreign_winner(
    Box::new(TestCommitter::new(
        CommitAnswer::WriteThenConflict { offset: 0 },
        filesystem_listing(),
    )),
    Some(OTHER_TXN),
    None,
    false
)]
#[case::foreign_winner_reported_later_version(
    Box::new(TestCommitter::new(
        CommitAnswer::WriteThenConflict { offset: 1 },
        filesystem_listing(),
    )),
    Some(OTHER_TXN),
    None,
    false
)]
#[case::no_winner_discovery_cannot_detect_a_landed_first_attempt(
    Box::new(TestCommitter::new(
        CommitAnswer::WriteThenConflict { offset: 0 },
        failing_listing(usize::MAX, None),
    )),
    None,
    None,
    false
)]
#[case::no_winner_discovery_reported_later_version(
    Box::new(TestCommitter::new(
        CommitAnswer::WriteThenConflict { offset: 1 },
        failing_listing(usize::MAX, None),
    )),
    None,
    None,
    false
)]
fn commit_checks_the_target_version_for_a_landed_attempt(
    #[case] committer: Box<dyn Committer>,
    #[case] winner: Option<&str>,
    #[case] retryable_error: Option<&str>,
    #[case] committed: bool,
) -> Result<()> {
    // GIVEN: A committer for the case, and an optional winner at version 1 written before commit.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?, committer)?;
    if let Some(winner) = winner {
        write_raw_winners(&url, &[vec![winner]], "");
    }

    // WHEN: The commit conflicts, and the case's retry runs when the commit is retryable.
    let mut result = txn.commit(engine)?;
    if let Some(message) = retryable_error {
        let CommitResult::Retryable(retryable) = result else {
            return Err(KernelError::internal_error("expected a retryable commit").into());
        };
        assert!(
            retryable.error.to_string().contains(message),
            "{}",
            retryable.error
        );
        result = retryable.transaction.commit(engine)?;
    }

    // THEN: The commit lands at version 1 when the case expects it, and conflicts otherwise.
    if committed {
        let committed = result.unwrap_committed();
        assert_eq!(committed.commit_version(), 1);
        assert_eq!(committed.post_commit_snapshot().unwrap().version(), 1);
    } else {
        assert_eq!(result.unwrap_conflicted().conflict_version(), 1);
    }
    Ok(())
}

/// A winner that holds this transaction's txnId and another txnId is not a landed attempt. The
/// commit returns an error, which is not retryable.
#[test]
fn commit_returns_an_error_for_a_winner_with_two_txn_ids() -> Result<()> {
    // GIVEN: A winner at version 1 that holds this transaction's txnId and another.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    write_raw_winners(
        &url,
        &[vec![OWN_TXN, OTHER_TXN]],
        txn.commit_attempts.txn_id(),
    );

    // WHEN: The commit reads the winners.
    let error = txn.commit(engine).unwrap_err();

    // THEN: The outcome is unknown, and the source names the mixed txnId.
    let is_mixed = matches!(
        &error,
        Error::Kernel(KernelError::CommitOutcomeUnknown { source, .. })
            if matches!(
                source.as_ref(),
                Error::Kernel(error) if matches!(
                    error.without_backtrace(),
                    KernelError::InvalidTransactionState(message)
                        if message.contains("and another txnId")
                )
            )
    );
    assert!(is_mixed, "unexpected error: {error}");
    Ok(())
}

#[test]
fn cancellation_during_the_landed_check_gives_outcome_unknown() -> Result<()> {
    // GIVEN: A transaction that conflicts with a winner at version 1. The committer cancels the
    // token after it lists the winners.
    let (plain, url, _tempdir) = setup_table()?;
    let plain = plain.as_ref();
    let token = Arc::new(TestCancellationToken::default());
    let committer = TestCommitter::new(CommitAnswer::Conflict, cancel_after_listing(token.clone()));
    let txn = write_txn(plain, &latest_snapshot(plain, &url)?, Box::new(committer))?;
    assert_eq!(commit_winner(plain, &url)?, 1);
    let cancellable = CancellableEngine::new(plain, token);

    // WHEN: The commit lists the winners and then reads the first winner for the landed check.
    let error = txn.commit(&cancellable).unwrap_err();

    // THEN: The outcome is unknown, the source is the cancellation, and the commit is not
    // retryable.
    let is_cancelled = matches!(
        &error,
        Error::Kernel(KernelError::CommitOutcomeUnknown { source, .. })
            if matches!(
                source.as_ref(),
                Error::Kernel(error) if matches!(error.without_backtrace(), KernelError::Cancelled)
            )
    );
    assert!(is_cancelled, "unexpected error: {error}");
    Ok(())
}

/// A retry of a commit whose earlier attempt landed cannot check for that attempt when the
/// committer cannot list winners, so the outcome is unknown.
#[test]
fn retry_without_winner_listing_is_outcome_unknown() -> Result<()> {
    // GIVEN: The first commit wrote version 1 and then reported an IO error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let committer = TestCommitter::new(CommitAnswer::WriteThenFail, unlisted());
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?, Box::new(committer))?;
    let CommitResult::Retryable(retryable) = txn.commit(engine)? else {
        return Err(KernelError::internal_error("expected a retryable commit").into());
    };

    // WHEN: The retry conflicts and the committer cannot list the winners.
    let error = retryable.transaction.commit(engine).unwrap_err();

    // THEN: The retry fails with an unknown outcome, and the source says that the committer
    // cannot list the winners.
    let is_outcome_unknown = matches!(
        &error,
        Error::Kernel(KernelError::CommitOutcomeUnknown { source, .. })
            if matches!(
                source.as_ref(),
                Error::Kernel(source) if matches!(source.without_backtrace(), KernelError::Unsupported(_))
            )
    );
    assert!(is_outcome_unknown, "unexpected error: {error}");
    assert!(
        error
            .to_string()
            .contains("The outcome of the commit at version"),
        "unexpected message: {error}"
    );
    Ok(())
}

/// The post-commit snapshot of a landed attempt holds the in-commit timestamp of the landed commit,
/// because every attempt of a transaction computes the same one.
#[test]
fn commit_of_a_landed_attempt_keeps_the_in_commit_timestamp() -> Result<()> {
    // GIVEN: An in-commit timestamp table whose first attempt landed and then reported an IO error.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = Url::from_directory_path(tempdir.path()).unwrap();
    let engine = SyncEngine::new();
    let schema = crate::unit_test_utils::test_schema_flat();
    let ict = [("delta.enableInCommitTimestamps", "true")];
    let snapshot = create_table(url.as_str(), schema, "e", true)
        .with_table_properties(ict)
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();
    let txn = write_txn(
        &engine,
        &snapshot,
        Box::new(TestCommitter::new(
            CommitAnswer::WriteThenFail,
            filesystem_listing(),
        )),
    )?;
    let CommitResult::Retryable(retryable) = txn.commit(&engine)? else {
        return Err(KernelError::internal_error("expected a retryable commit").into());
    };

    // WHEN: The retry commits and finds the landed attempt.
    let committed = retryable
        .transaction
        .commit(&engine)?
        .unwrap_post_commit_snapshot();

    // THEN: The post-commit snapshot holds the in-commit timestamp of the landed commit.
    let landed = latest_snapshot(&engine, &url)?;
    assert_eq!(committed.version(), landed.version());
    let ict = |snapshot: &SnapshotRef| snapshot.reader().get_in_commit_timestamp(&engine);
    assert_eq!(ict(&committed)?, ict(&landed)?);
    assert!(ict(&landed)?.is_some());
    Ok(())
}

#[test]
fn commit_returns_committed_for_a_landed_create_table_attempt() -> Result<()> {
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = Url::from_directory_path(tempdir.path()).unwrap();
    let engine = SyncEngine::new();
    let schema = crate::unit_test_utils::test_schema_flat();
    // GIVEN: A create-table commit that landed at version 0 and then reported an IO error.
    let txn = create_table(url.as_str(), schema, "e", true).build(
        &engine,
        Box::new(TestCommitter::new(
            CommitAnswer::WriteThenFail,
            filesystem_listing(),
        )),
    )?;
    let CommitResult::Retryable(retryable) = txn.commit(&engine)? else {
        return Err(KernelError::internal_error("expected a retryable commit").into());
    };

    // WHEN: The retry finds the landed attempt.
    let committed = retryable.transaction.commit(&engine)?.unwrap_committed();

    // THEN: The transaction is committed at version 0.
    assert_eq!(committed.commit_version(), 0);
    Ok(())
}

/// The data file of `table-with-dv-small`, which already holds a deletion vector in its log.
const DV_TABLE_FILE: &str = "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet";

/// A deletion vector descriptor for [`DV_TABLE_FILE`] that differs from the one in its log. A
/// descriptor equal to the logged one makes the commit fail for a duplicate DV ID.
fn dv_descriptor() -> DeletionVectorDescriptor {
    DeletionVectorDescriptor {
        storage_type: DeletionVectorStorageType::PersistedRelative,
        path_or_inline_dv: "vBn[lx{q8@P<9BNH/isB".to_string(),
        offset: Some(1),
        size_in_bytes: 36,
        cardinality: 2,
    }
}

/// Each case stages one change after an attempt that landed. `crc-full` supports domain metadata
/// and row tracking.
#[rstest]
#[case::add_files("table-without-dv-small", |_: &dyn Engine, mut txn: Transaction| {
    let add = nullable_add_files(&["extra.parquet"]);
    txn.add_files(Box::new(ArrowEngineData::new(add)));
    Ok(txn)
})]
#[case::remove_files("table-without-dv-small", |engine: &dyn Engine, mut txn: Transaction| {
    let snapshot = txn.read_snapshot_opt.clone().unwrap();
    for metadata in snapshot.scan_builder().build()?.scan_metadata(engine)? {
        txn.remove_files(metadata?.scan_files);
    }
    Ok(txn)
})]
#[case::with_transaction_id("table-without-dv-small", |_: &dyn Engine, txn: Transaction| {
    Ok(txn.with_transaction_id("app".to_string(), 1))
})]
#[case::with_domain_metadata("crc-full", |_: &dyn Engine, txn: Transaction| {
    Ok(txn.with_domain_metadata("app.added".to_string(), "configuration".to_string()))
})]
#[case::with_domain_metadata_removed("crc-full", |_: &dyn Engine, txn: Transaction| {
    Ok(txn.with_domain_metadata_removed("app.removed".to_string()))
})]
#[case::with_commit_info("table-without-dv-small", |_: &dyn Engine, txn: Transaction| {
    let value = StringArray::from(vec!["value"]);
    let commit_info = crate::unit_test_utils::string_array_to_engine_data(value);
    Ok(txn.with_commit_info(commit_info, crate::schema::schema_ref! { nullable "a": STRING }))
})]
#[case::with_operation_metrics("table-without-dv-small", |_: &dyn Engine, txn: Transaction| {
    Ok(txn.with_operation_metrics([("numFiles", Some("1"))]))
})]
#[case::update_deletion_vectors("table-with-dv-small", |engine: &dyn Engine, mut txn: Transaction| {
    let snapshot = txn.read_snapshot_opt.clone().unwrap();
    let existing = snapshot.scan_builder().build()?.scan_metadata(engine)?;
    let existing = existing.map(|metadata| metadata.map(|metadata| metadata.scan_files));
    let new_dvs = HashMap::from([(DV_TABLE_FILE.to_string(), dv_descriptor())]);
    txn.update_deletion_vectors(new_dvs, existing)?;
    Ok(txn)
})]
#[case::with_row_tracking_high_water_mark("crc-full", |_: &dyn Engine, txn: Transaction| {
    Ok(txn.with_row_tracking_high_water_mark(1_000)?)
})]
fn commit_fails_for_a_landed_attempt_after_more_changes_were_staged(
    #[case] table: &str,
    #[case] stage: fn(&dyn Engine, Transaction) -> Result<Transaction>,
) -> Result<()> {
    // GIVEN: An attempt that landed at version 1 and then reported an IO error.
    let (url, _tempdir) = copy_test_table(table)?;
    let engine = &SyncEngine::new();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(TestCommitter::new(
            CommitAnswer::WriteThenFail,
            filesystem_listing(),
        )),
    )?;
    let CommitResult::Retryable(retryable) = txn.commit(engine)? else {
        return Err(KernelError::internal_error("expected a retryable commit").into());
    };
    let landed_version = retryable.transaction.get_commit_version();
    let txn = stage(engine, retryable.transaction)?;

    // WHEN: The retry commits with the staged change.
    let result = txn.commit(engine);

    // THEN: Kernel cannot tell whether the landed attempt holds the change.
    assert!(
        matches!(
            &result,
            Err(Error::Kernel(KernelError::AmbiguousLandedAttempt { version }))
                if *version == landed_version
        ),
        "unexpected result: {result:?}"
    );
    Ok(())
}

/// Stages one change on a declarative transaction. The second argument is the transaction, and
/// the third is the state that keeps the staged relations alive.
#[cfg(feature = "declarative-plans")]
type DeclarativeStage = fn(
    &Declarative,
    &mut Transaction<UpdateTable, Declarative>,
    &ScopedSyncPlanExecutor,
    &dyn Engine,
) -> Result<()>;

/// Retains one batch in `state` as a relation named `name`.
#[cfg(feature = "declarative-plans")]
fn relation_ref(
    state: &ScopedSyncPlanExecutor,
    name: &str,
    batch: RecordBatch,
) -> KernelResult<RelationRef> {
    let schema = Arc::new(StructType::try_from_arrow(batch.schema())?);
    state.create_ref(name, schema, batch)
}

/// Builds a declarative update-table transaction on version 0 that conflicts at version 1, and
/// commits it once so that its first attempt lands at version 1 and reports an IO error.
#[cfg(feature = "declarative-plans")]
fn declarative_landed_retry(
    engine: &dyn Engine,
    url: &Url,
) -> Result<(
    Declarative,
    ScopedSyncPlanExecutor,
    Transaction<UpdateTable, Declarative>,
)> {
    let helper = Declarative::default();
    let state = helper.new_state(None);
    let txn = helper.build_txn(
        latest_snapshot(engine, url)?.update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true,
        ),
        engine,
        Box::new(TestCommitter::new(
            CommitAnswer::WriteThenFail,
            filesystem_listing(),
        )),
    )?;
    let CommitResult::Retryable(retryable) = helper.commit(txn, engine, &state)? else {
        return Err(KernelError::internal_error("expected a retryable commit").into());
    };
    Ok((helper, state, retryable.transaction))
}

/// Each case stages one relation after a landed declarative attempt. `DeclarativeStage` runs
/// before the retry, so its change must be staged on the retry transaction.
#[cfg(feature = "declarative-plans")]
#[rstest]
#[case::add_files_ref(|helper: &Declarative, txn: &mut Transaction<UpdateTable, Declarative>, state: &ScopedSyncPlanExecutor, _: &dyn Engine| {
    add_dummy_file(helper, txn, state)?;
    Ok(())
})]
#[case::remove_files_ref(|helper: &Declarative, txn: &mut Transaction<UpdateTable, Declarative>, state: &ScopedSyncPlanExecutor, engine: &dyn Engine| {
    let snapshot = txn.read_snapshot_opt.clone().unwrap();
    for metadata in snapshot.scan_builder().build()?.scan_metadata(engine)? {
        helper.remove_files(txn, metadata?.scan_files, state)?;
    }
    Ok(())
})]
fn declarative_commit_fails_for_a_landed_attempt_after_more_changes_were_staged(
    #[case] stage: DeclarativeStage,
) -> Result<()> {
    // GIVEN: A declarative attempt that landed at version 1 and then reported an IO error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let (helper, state, mut txn) = declarative_landed_retry(engine, &url)?;

    // WHEN: The retry stages a change and commits.
    stage(&helper, &mut txn, &state, engine)?;
    let result = helper.commit(txn, engine, &state);

    // THEN: Kernel cannot tell whether the landed attempt holds the change.
    assert!(
        matches!(
            &result,
            Err(Error::Kernel(KernelError::AmbiguousLandedAttempt {
                version: 1
            }))
        ),
        "unexpected result: {result:?}"
    );
    Ok(())
}

/// A declarative DV update staged after a landed attempt fails the pre-commit validation, which
/// rejects staged DV updates before the landed check runs. The retry therefore never returns
/// `AmbiguousLandedAttempt`.
#[cfg(feature = "declarative-plans")]
#[test]
fn declarative_dv_update_after_a_landed_attempt_is_unsupported_before_the_landed_check()
-> Result<()> {
    // GIVEN: A declarative attempt that landed at version 1 and then reported an IO error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let (helper, state, mut txn) = declarative_landed_retry(engine, &url)?;
    let batch = dummy_add_file(&txn)?;
    let new_dvs = relation_ref(&state, "dvs", batch.clone())?;
    let existing = relation_ref(&state, "existing", batch)?;
    txn.update_deletion_vectors_ref(new_dvs, existing);

    // WHEN: The retry commits with the DV update staged after the landed attempt.
    let result = helper.commit(txn, engine, &state);

    // THEN: The commit is unsupported, and the error does not report an ambiguous landed attempt.
    let is_unsupported = matches!(
        &result,
        Err(Error::Kernel(error))
            if matches!(error.without_backtrace(), KernelError::Unsupported(_))
    );
    assert!(is_unsupported, "unexpected result: {result:?}");
    Ok(())
}

/// A declarative retry commits at the landed version when nothing was staged after the attempt.
#[cfg(feature = "declarative-plans")]
#[test]
fn declarative_retry_after_a_landed_attempt_commits_at_the_landed_version() -> Result<()> {
    // GIVEN: A declarative attempt that landed at version 1 and then reported an IO error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let (helper, state, txn) = declarative_landed_retry(engine, &url)?;

    // WHEN: The retry commits without staging anything after the landed attempt.
    let committed = helper.commit(txn, engine, &state)?.unwrap_committed();

    // THEN: The transaction is committed at the landed version.
    assert_eq!(committed.commit_version(), 1);
    Ok(())
}

/// A relation with a schema that the staging method rejects, and the staging method under test.
#[cfg(feature = "declarative-plans")]
type FailingStage =
    fn(&mut Transaction<UpdateTable, Declarative>, &ScopedSyncPlanExecutor) -> KernelResult<()>;

/// A staging call that fails its schema check does not count as staging. The retry after it
/// still commits at the landed version.
#[cfg(feature = "declarative-plans")]
#[rstest]
#[case::add_files_ref(|txn: &mut Transaction<UpdateTable, Declarative>, state: &ScopedSyncPlanExecutor| {
    let batch = RecordBatch::try_from_iter([("path", Arc::new(StringArray::from(vec!["p"])) as ArrayRef)])
        .map_err(KernelError::from)?;
    txn.add_files_ref(relation_ref(state, "adds", batch)?)
})]
#[case::remove_files_ref(|txn: &mut Transaction<UpdateTable, Declarative>, state: &ScopedSyncPlanExecutor| {
    let batch = RecordBatch::try_from_iter([("path", Arc::new(StringArray::from(vec!["p"])) as ArrayRef)])
        .map_err(KernelError::from)?;
    txn.remove_files_ref(relation_ref(state, "removes", batch)?)
})]
fn failed_declarative_staging_after_a_landed_attempt_does_not_count_as_staging(
    #[case] stage: FailingStage,
) -> Result<()> {
    // GIVEN: A declarative attempt that landed at version 1 and then reported an IO error.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let (helper, state, mut txn) = declarative_landed_retry(engine, &url)?;

    // WHEN: The retry stages a relation with a wrong schema, which fails, and then commits.
    let staged = stage(&mut txn, &state);
    let is_schema_error = matches!(
        &staged,
        Err(error) if matches!(error.without_backtrace(), KernelError::Schema(_))
    );
    assert!(is_schema_error, "unexpected staging result: {staged:?}");
    let committed = helper.commit(txn, engine, &state)?.unwrap_committed();

    // THEN: The retry commits at the landed version.
    assert_eq!(committed.commit_version(), 1);
    Ok(())
}

// === into_next_attempt ===

#[test]
fn next_attempt_snapshot_of_a_filesystem_table_is_not_catalog_managed() -> Result<()> {
    // GIVEN: A filesystem table with one winner at version 1 after the transaction read version 0.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    assert_eq!(commit_winner(engine, &url)?, 1);
    let view = txn.commit(engine)?.unwrap_conflicted();

    // WHEN: The engine starts the next attempt.
    let (snapshot, _committer) = view.into_next_attempt(engine)?;

    // THEN: The snapshot ends at the winner, and its table is not catalog-managed.
    assert_eq!(snapshot.version(), 1);
    assert!(!snapshot.table_configuration().is_catalog_managed());
    Ok(())
}

#[test]
fn next_attempt_commits_after_the_last_winner() -> Result<()> {
    // GIVEN: Two winners land after the transaction read version 0.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    let first_txn_id = txn.commit_attempts.txn_id().to_string();
    assert_eq!(commit_winner(engine, &url)?, 1);
    assert_eq!(commit_winner(engine, &url)?, 2);
    let view = txn.commit(engine)?.unwrap_conflicted();

    // WHEN: The engine starts the next attempt and commits it.
    let (snapshot, committer) = view.into_next_attempt(engine)?;
    assert_eq!(snapshot.version(), 2);
    let next = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(engine, committer)?;
    let next_txn_id = next.commit_attempts.txn_id().to_string();
    let committed = next.commit(engine)?.unwrap_committed();

    // THEN: The commit lands after the winners and uses a new txnId.
    assert_eq!(committed.commit_version(), 3);
    assert_ne!(next_txn_id, first_txn_id);
    Ok(())
}

#[test]
fn next_attempt_without_winners_is_unsupported() -> Result<()> {
    // GIVEN: A committer that cannot list the winners.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(TestCommitter::new(CommitAnswer::Conflict, unlisted())),
    )?;
    let view = txn.commit(engine)?.unwrap_conflicted();

    // WHEN: The engine asks for the next attempt.
    let Err(error) = view.into_next_attempt(engine) else {
        return Err(KernelError::internal_error("expected an error").into());
    };

    // THEN: Kernel refuses, because it cannot build the snapshot after the conflict.
    let is_unsupported = matches!(
        &error,
        Error::Kernel(error) if matches!(error.without_backtrace(), KernelError::Unsupported(_))
    );
    assert!(is_unsupported, "unexpected error: {error}");
    Ok(())
}

#[test]
fn next_attempt_stops_at_the_last_listed_winner() -> Result<()> {
    // GIVEN: Winners at versions 1 and 2 exist, but the committer lists only version 1.
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let listing: Listing = Box::new(|engine, table_root, version| {
        let listed = FileSystemCommitter::new().get_winning_commits(engine, table_root, version)?;
        let first = listed.into_commits().into_iter().take(1).collect();
        Ok(WinningCommits::try_new(
            table_root, version, version, first,
        )?)
    });
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(TestCommitter::new(CommitAnswer::Conflict, listing)),
    )?;
    assert_eq!(commit_winner(engine, &url)?, 1);
    assert_eq!(commit_winner(engine, &url)?, 2);
    let view = txn.commit(engine)?.unwrap_conflicted();

    // WHEN: The engine starts the next attempt and commits it.
    let (snapshot, committer) = view.into_next_attempt(engine)?;

    // THEN: The snapshot stops at version 1, so the next commit targets version 2, which exists.
    assert_eq!(snapshot.version(), 1);
    let next = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(engine, committer)?;
    let next_view = next.commit(engine)?.unwrap_conflicted();
    assert_eq!(next_view.conflict_version(), 2);
    Ok(())
}
