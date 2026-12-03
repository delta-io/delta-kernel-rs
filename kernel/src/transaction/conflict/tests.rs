use std::sync::Arc;

use rstest::rstest;
use tempfile::TempDir;
use url::Url;

use crate::arrow::array::StringArray;
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata, WinningCommits,
};
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::SyncEngine;
use crate::engine_data::FilteredEngineData;
use crate::path::ParsedLogPath;
#[cfg(feature = "declarative-plans")]
use crate::transaction::Declarative;
#[cfg(feature = "declarative-plans")]
use crate::transaction::test_utils::{TransactionTestHelper, add_dummy_file};
use crate::transaction::{CommitResult, Transaction, UpdateTableOperation};
use crate::unit_test_utils::{assert_result_error_with_message, copy_test_table};
use crate::{
    Engine, Error, KernelError, KernelResult, KernelResultIterator, Result, Snapshot, SnapshotRef,
    Version,
};

/// Reports a conflict at every commit version and keeps the default `get_winning_commits`.
struct ConflictOnlyCommitter;

impl Committer for ConflictOnlyCommitter {
    fn commit(
        &self,
        _engine: &dyn Engine,
        _actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        Ok(CommitResponse::Conflict {
            version: commit_metadata.version(),
        })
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

/// Reports a conflict at every commit version and fails `get_winning_commits` with an IO error.
struct IoErrorListingCommitter;

impl Committer for IoErrorListingCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        ConflictOnlyCommitter.commit(engine, actions, commit_metadata)
    }

    fn get_winning_commits(
        &self,
        _engine: &dyn Engine,
        _table_root: &Url,
        _conflict_version: Version,
    ) -> Result<WinningCommits> {
        Err(KernelError::IOError(std::io::Error::other("simulated listing error")).into())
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

/// Writes each commit with a [`FileSystemCommitter`], and then reports a conflict at its version
/// plus the offset, as a storage client that retries a landed write does. An offset above zero
/// breaks the `CommitResponse::Conflict` contract, which names the attempted version. The first
/// `n` winner listings fail, where `n` is the count. The first failure is the given error, if there
/// is one. The others fail as a committer without winner discovery does.
struct LandThenConflictCommitter(
    std::cell::Cell<usize>,
    std::cell::Cell<Option<KernelError>>,
    Version,
);

impl Committer for LandThenConflictCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let version = commit_metadata.version() + self.2;
        FileSystemCommitter::new().commit(engine, actions, commit_metadata)?;
        Ok(CommitResponse::Conflict { version })
    }

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> Result<WinningCommits> {
        if let Some(remaining) = self.0.get().checked_sub(1) {
            self.0.set(remaining);
            return Err(self
                .1
                .take()
                .unwrap_or_else(|| KernelError::unsupported("no winner discovery"))
                .into());
        }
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

/// Writes each commit with a [`FileSystemCommitter`], and then reports a backtraced IO error for
/// it.
struct LandThenFailCommitter;

impl Committer for LandThenFailCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        match FileSystemCommitter::new().commit(engine, actions, commit_metadata)? {
            CommitResponse::Committed { .. } => {
                Err(timed_out_with_backtrace("simulated error after the write"))
            }
            response => Ok(response),
        }
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        executor: &dyn crate::plans::ScopedPlanExecutor,
        actions: Box<dyn Iterator<Item = crate::plans::RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        match FileSystemCommitter::new().commit_declarative(executor, actions, commit_metadata)? {
            CommitResponse::Committed { .. } => {
                Err(timed_out_with_backtrace("simulated error after the write"))
            }
            response => Ok(response),
        }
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

/// Copies a small path-based table without deletion vectors. The table is at version 0.
fn setup_table() -> Result<(Arc<dyn Engine>, Url, TempDir)> {
    let (url, tempdir) = copy_test_table("table-without-dv-small")?;
    Ok((Arc::new(SyncEngine::new()), url, tempdir))
}

fn latest_snapshot(engine: &dyn Engine, url: &Url) -> Result<SnapshotRef> {
    Snapshot::builder_for(url.clone()).build(engine)
}

fn write_txn(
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

/// Writes one raw commit file for each entry of `winners`, from version 1, with one action per
/// line. `OWN` in an action is replaced with `txn_id`.
fn write_raw_winners(url: &Url, winners: &[Vec<&str>], txn_id: &str) {
    let log_dir = url.to_file_path().unwrap().join("_delta_log");
    for (version, actions) in (1u64..).zip(winners) {
        let body = actions.join("\n").replace("OWN", txn_id);
        std::fs::write(log_dir.join(format!("{version:020}.json")), body).unwrap();
    }
}

// === get_winning_commits ===

#[test]
fn get_winning_commits_lists_the_winners_when_called() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    assert_eq!(commit_winner(engine, &url)?, 1);
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    assert_eq!(conflicted.conflict_version(), 1);
    // A winner after the conflict is listed too: the call reads the log, not the commit result.
    assert_eq!(commit_winner(engine, &url)?, 2);

    let winners = conflicted.get_winning_commits(engine)?;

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

#[rstest]
#[case::unsupported(Box::new(ConflictOnlyCommitter), |error: &Error| {
    matches!(error, Error::Kernel(error)
        if matches!(error.without_backtrace(), KernelError::Unsupported(message)
            if message.contains("does not support winning commit discovery")))
})]
#[case::io(Box::new(IoErrorListingCommitter), |error: &Error| {
    matches!(error, Error::Kernel(error)
        if matches!(error.without_backtrace(), KernelError::IOError(_)))
})]
fn get_winning_commits_returns_the_committer_error_unchanged(
    #[case] committer: Box<dyn Committer>,
    #[case] is_expected: fn(&Error) -> bool,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?, committer)?;
    let conflicted = txn.into_conflicted(1);

    let error = conflicted.get_winning_commits(engine).unwrap_err();

    assert!(is_expected(&error), "unexpected error: {error}");
    Ok(())
}

// === find_landed_attempt ===

const OTHER_TXN: &str = r#"{"commitInfo":{"txnId":"other"}}"#;
const OWN_TXN: &str = r#"{"commitInfo":{"txnId":"OWN"}}"#;

type ErrorCheck = fn(&KernelError) -> bool;

#[rstest]
#[case::own_txn_id_in_two_rows(vec![vec![OWN_TXN, OWN_TXN]], Ok(Some(1)))]
#[case::unreadable_winner(
    vec![vec!["{not json"]],
    Err((|error: &KernelError| error.to_string().contains("Json error")) as ErrorCheck)
)]
#[case::other_txn_ids(
    vec![vec![OTHER_TXN, r#"{"commitInfo":{"txnId":"third"}}"#]],
    Ok(None)
)]
#[case::no_txn_id(
    vec![vec![r#"{"txn":{"appId":"app","version":1}}"#, r#"{"commitInfo":{}}"#]],
    Ok(None)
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
    #[case] expected: KernelResult<Option<Version>, ErrorCheck>,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    write_raw_winners(&url, &winners, "OWN");
    let winners = FileSystemCommitter::new().get_winning_commits(engine, &url, 1)?;

    let landed = super::find_landed_winner(engine, &winners, "OWN");

    match expected {
        Ok(version) => assert_eq!(landed?.map(|winner| winner.version), version),
        Err(is_expected) => {
            let error = landed.unwrap_err();
            assert!(is_expected(&error), "unexpected error: {error}");
        }
    }
    Ok(())
}

#[rstest]
#[case::lost_response(Box::new(LandThenFailCommitter), None, Some("after the write"), true)]
#[case::storage_retry(
    Box::new(LandThenConflictCommitter(0.into(), None.into(), 0)),
    None,
    None,
    true
)]
#[case::reported_later_version(
    Box::new(LandThenConflictCommitter(0.into(), None.into(), 1)),
    None,
    None,
    true
)]
#[case::listing_io_error(
    Box::new(LandThenConflictCommitter(1.into(), Some(listing_io_error()).into(), 0)),
    None,
    Some("simulated listing error"),
    true
)]
#[case::listing_other_error(
    Box::new(LandThenConflictCommitter(
        1.into(),
        Some(KernelError::generic("simulated check error")).into(),
        0,
    )),
    None,
    Some("simulated check error"),
    true
)]
#[case::foreign_winner(Box::new(FileSystemCommitter::new()), Some(OTHER_TXN), None, false)]
#[case::foreign_winner_reported_later_version(
    Box::new(LandThenConflictCommitter(0.into(), None.into(), 1)),
    Some(OTHER_TXN),
    None,
    false
)]
#[case::no_winner_discovery(
    Box::new(LandThenConflictCommitter(usize::MAX.into(), None.into(), 0)),
    None,
    None,
    false
)]
#[case::no_winner_discovery_reported_later_version(
    Box::new(LandThenConflictCommitter(usize::MAX.into(), None.into(), 1)),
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
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?, committer)?;
    if let Some(winner) = winner {
        write_raw_winners(&url, &[vec![winner]], "");
    }

    let mut result = txn.commit(engine)?;
    if let Some(message) = retryable_error {
        let CommitResult::Retryable(retryable) = result else {
            panic!("expected a retryable result");
        };
        assert!(
            retryable.error.to_string().contains(message),
            "{}",
            retryable.error
        );
        result = retryable.transaction.commit(engine)?;
    }

    if committed {
        let committed = result.unwrap_committed();
        assert_eq!(committed.commit_version(), 1);
        assert_eq!(committed.post_commit_snapshot().unwrap().version(), 1);
    } else {
        assert_eq!(result.unwrap_conflicted().conflict_version(), 1);
    }
    Ok(())
}

/// The result is `Retryable` with an IO error. An IO error keeps its kind, and another check error
/// is wrapped.
#[rstest]
#[case::backtraced_listing_error(
    Box::new(LandThenConflictCommitter(1.into(), Some(timed_out_with_backtrace("listing")).into(), 0)),
    vec![],
    std::io::ErrorKind::TimedOut,
    "listing"
)]
#[case::own_and_other_txn_id(
    Box::new(FileSystemCommitter::new()),
    vec![OWN_TXN, OTHER_TXN],
    std::io::ErrorKind::Other,
    "holds this txnId and another txnId"
)]
fn commit_returns_retryable_with_an_io_error(
    #[case] committer: Box<dyn Committer>,
    #[case] winner: Vec<&str>,
    #[case] kind: std::io::ErrorKind,
    #[case] message: &str,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?, committer)?;
    if !winner.is_empty() {
        write_raw_winners(&url, &[winner], txn.commit_attempts.txn_id());
    }

    let CommitResult::Retryable(retryable) = txn.commit(engine)? else {
        panic!("expected a retryable result");
    };

    let KernelError::IOError(error) = retryable.error.without_backtrace() else {
        panic!("expected an IO error: {}", retryable.error);
    };
    assert_eq!(error.kind(), kind);
    assert!(error.to_string().contains(message), "{error}");
    Ok(())
}

#[test]
fn commit_returns_a_cancelled_check() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let committer = LandThenConflictCommitter(1.into(), Some(KernelError::Cancelled).into(), 0);
    let txn = write_txn(engine, &latest_snapshot(engine, &url)?, Box::new(committer))?;

    let result = txn.commit(engine);

    assert!(
        matches!(result, Err(Error::Kernel(KernelError::Cancelled))),
        "{result:?}"
    );
    Ok(())
}

/// Lands an attempt whose check in `commit` fails as a committer without winner discovery does, so
/// that `commit` returns the conflict. With `staged_more`, a first check fails with an IO error,
/// and a `txn` ID is staged before the retry.
fn landed_conflict(
    engine: &dyn Engine,
    url: &Url,
    staged_more: bool,
) -> Result<crate::transaction::ConflictedTransaction> {
    let failures = 1 + usize::from(staged_more);
    let committer = Box::new(LandThenConflictCommitter(
        failures.into(),
        staged_more.then(listing_io_error).into(),
        0,
    ));
    let mut txn = write_txn(engine, &latest_snapshot(engine, url)?, committer)?;
    if staged_more {
        let CommitResult::Retryable(retryable) = txn.commit(engine)? else {
            panic!("expected a retryable result");
        };
        txn = retryable
            .transaction
            .with_transaction_id("app".to_string(), 1);
    }
    Ok(txn.commit(engine)?.unwrap_conflicted())
}

/// Checks the error for an attempt that landed at version 1.
fn assert_landed_error(error: Error, staged_more: bool) {
    let error = match error {
        Error::Kernel(error) => error,
        error => panic!("unexpected error: {error}"),
    };
    match (error.without_backtrace(), staged_more) {
        (KernelError::AlreadyCommitted { version: 1 }, false) => {}
        (error @ KernelError::AmbiguousLandedAttempt { version: 1 }, true) => {
            let message = error.to_string();
            assert!(
                message.contains("staged after the first commit call"),
                "{message}"
            );
        }
        (error, _) => panic!("unexpected error: {error}"),
    }
}

#[rstest]
fn get_winning_commits_refuses_a_landed_attempt_that_commit_could_not_check(
    #[values(false, true)] staged_more: bool,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let conflicted = landed_conflict(engine.as_ref(), &url, staged_more)?;

    let result = conflicted.get_winning_commits(engine.as_ref());

    assert_landed_error(result.unwrap_err(), staged_more);
    Ok(())
}

#[test]
fn get_winning_commits_refuses_a_landed_create_table_attempt() -> Result<()> {
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = Url::from_directory_path(tempdir.path()).unwrap();
    let engine = SyncEngine::new();
    let schema = crate::unit_test_utils::test_schema_flat();
    let committer = Box::new(LandThenConflictCommitter(1.into(), None.into(), 0));
    let txn = crate::transaction::create_table::create_table(url.as_str(), schema, "e", true)
        .build(&engine, committer)?;
    let conflicted = txn.commit(&engine)?.unwrap_conflicted();

    let result = conflicted.get_winning_commits(&engine);

    assert!(
        matches!(&result, Err(Error::Kernel(KernelError::AlreadyCommitted { version: 0 }))),
        "unexpected result: {result:?}"
    );
    Ok(())
}

/// The post-commit snapshot of a landed attempt holds the in-commit timestamp of the landed commit,
/// because every attempt of a transaction computes the same one.
#[test]
fn commit_of_a_landed_attempt_keeps_the_in_commit_timestamp() -> Result<()> {
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = Url::from_directory_path(tempdir.path()).unwrap();
    let engine = SyncEngine::new();
    let schema = crate::unit_test_utils::test_schema_flat();
    let ict = [("delta.enableInCommitTimestamps", "true")];
    let snapshot = crate::transaction::create_table::create_table(url.as_str(), schema, "e", true)
        .with_table_properties(ict)
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();
    let txn = write_txn(&engine, &snapshot, Box::new(LandThenFailCommitter))?;
    let CommitResult::Retryable(retryable) = txn.commit(&engine)? else {
        panic!("expected a retryable result");
    };

    let committed = retryable
        .transaction
        .commit(&engine)?
        .unwrap_post_commit_snapshot();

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
    let txn = crate::transaction::create_table::create_table(url.as_str(), schema, "e", true)
        .build(&engine, Box::new(LandThenFailCommitter))?;
    let CommitResult::Retryable(retryable) = txn.commit(&engine)? else {
        panic!("expected a retryable result");
    };

    let committed = retryable.transaction.commit(&engine)?.unwrap_committed();

    assert_eq!(committed.commit_version(), 0);
    Ok(())
}

/// Each case stages one change after an attempt that landed. `crc-full` supports domain metadata.
#[rstest]
#[case::add_files("table-without-dv-small", |_: &dyn Engine, mut txn: Transaction| {
    let add = crate::unit_test_utils::nullable_add_files(&["extra.parquet"]);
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
fn commit_fails_for_a_landed_attempt_after_more_changes_were_staged(
    #[case] table: &str,
    #[case] stage: fn(&dyn Engine, Transaction) -> Result<Transaction>,
) -> Result<()> {
    let (url, _tempdir) = copy_test_table(table)?;
    let engine = &SyncEngine::new();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(LandThenFailCommitter),
    )?;
    let CommitResult::Retryable(retryable) = txn.commit(engine)? else {
        panic!("expected a retryable result");
    };
    let txn = stage(engine, retryable.transaction)?;

    let result = txn.commit(engine);

    assert!(
        matches!(
            &result,
            Err(Error::Kernel(KernelError::AmbiguousLandedAttempt { version: 1 }))
        ),
        "unexpected result: {result:?}"
    );
    assert_result_error_with_message(result, "staged after the first commit call");
    Ok(())
}

/// A declarative transaction that stages a file after a landed first attempt gets the ambiguous
/// result on retry.
#[cfg(feature = "declarative-plans")]
#[test]
fn declarative_commit_fails_for_a_landed_attempt_after_more_changes_were_staged() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let helper = Declarative::default();
    let state = helper.new_state(None);
    let txn = helper.build_txn(
        latest_snapshot(engine, &url)?.update_table(UpdateTableOperation::Write, "test-engine", true),
        engine,
        Box::new(LandThenFailCommitter),
    )?;
    let CommitResult::Retryable(retryable) = helper.commit(txn, engine, &state)? else {
        panic!("expected a retryable result");
    };
    let mut txn = retryable.transaction;
    add_dummy_file(&helper, &mut txn, &state)?;

    let result = helper.commit(txn, engine, &state);

    assert!(
        matches!(
            &result,
            Err(Error::Kernel(KernelError::AmbiguousLandedAttempt { version: 1 }))
        ),
        "unexpected result: {result:?}"
    );
    Ok(())
}
