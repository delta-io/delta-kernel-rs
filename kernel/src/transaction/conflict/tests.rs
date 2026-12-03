use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rstest::rstest;
use tempfile::TempDir;
use test_utils::read_actions_from_commit;
use url::Url;

use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use crate::arrow::array::StringArray;
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata, WinningCommits,
};
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::SyncEngine;
use crate::engine_data::FilteredEngineData;
use crate::expressions::{Expression, MapToStructOptions, Predicate, PredicateRef, Scalar, lit};
use crate::scan::PartitionValuesOptions;
use crate::scan::state::ScanFile;
use crate::schema::{DataType, SchemaRef, StructField, schema_ref};
use crate::table_properties::{COLUMN_MAPPING_MODE, ISOLATION_LEVEL, IsolationLevel};
use crate::transaction::FileChangeKind::{Add, Remove};
use crate::transaction::create_table::create_table;
use crate::transaction::data_layout::DataLayout;
use crate::transaction::exec_mode::StagedDataChanges as _;
use crate::transaction::{
    CommitResult, ConflictedTransaction, DomainChange, FileChange, FileChangeKind, FileEntry,
    ReadFiles, ReadScope, Reads, SchemaOperation, Transaction, TxnFacts, UpdateTableOperation,
    WinnerChanges,
};
use crate::unit_test_utils::{
    assert_result_error_with_message, copy_test_table, nullable_add_files,
};
use crate::{
    Engine, KernelError, KernelResult, KernelResultIterator, Result, Snapshot, SnapshotRef, Version,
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
    ) -> KernelResult<WinningCommits> {
        Err(KernelError::IOError(std::io::Error::other(
            "simulated listing error",
        )))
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
    ) -> KernelResult<WinningCommits> {
        if let Some(remaining) = self.0.get().checked_sub(1) {
            self.0.set(remaining);
            return Err(self
                .1
                .take()
                .unwrap_or_else(|| KernelError::unsupported("no winner discovery")));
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

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> KernelResult<WinningCommits> {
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

/// Delegates to a [`FileSystemCommitter`] and counts the commits that it makes.
struct CountingCommitter(Arc<AtomicUsize>);

impl Committer for CountingCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.0.fetch_add(1, Ordering::SeqCst);
        FileSystemCommitter::new().commit(engine, actions, commit_metadata)
    }

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> KernelResult<WinningCommits> {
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
    Ok(snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(engine, committer)?)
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

/// Writes a raw commit at version 1 that sets `delta.appendOnly=true` and keeps the schema.
fn write_append_only_winner(url: &Url) {
    let mut metadata = read_actions_from_commit(url, 0, "metaData")
        .unwrap()
        .remove(0);
    metadata["configuration"]["delta.appendOnly"] = "true".into();
    let action = serde_json::json!({ "metaData": metadata }).to_string();
    write_raw_winners(url, &[vec![action.as_str()]], "");
}

/// Writes a raw commit at version 1 that sets `delta.isolationLevel` to `level` and keeps the
/// schema.
fn write_isolation_level_winner(url: &Url, level: &str) {
    let mut metadata = read_actions_from_commit(url, 0, "metaData")
        .unwrap()
        .remove(0);
    metadata["configuration"][ISOLATION_LEVEL] = level.into();
    let action = serde_json::json!({ "metaData": metadata }).to_string();
    write_raw_winners(url, &[vec![action.as_str()]], "");
}

/// Writes a raw commit at version 1 with only a `protocol` action. The table features stay the
/// same, in the table-features form of the protocol.
fn write_protocol_only_winner(url: &Url) {
    let protocol = serde_json::json!({ "protocol": {
        "minReaderVersion": 1,
        "minWriterVersion": 7,
        "writerFeatures": ["appendOnly", "invariants"]
    }})
    .to_string();
    write_raw_winners(url, &[vec![protocol.as_str()]], "");
}

/// Stages a remove of every file of the transaction's read snapshot.
fn remove_all_files(engine: &dyn Engine, txn: &mut Transaction) -> Result<()> {
    txn.ack_row_tracking_preservation();
    let snapshot = txn.state.read_snapshot_opt.clone().unwrap();
    for metadata in snapshot.scan_builder().build()?.scan_metadata(engine)? {
        txn.remove_files(metadata?.scan_files);
    }
    Ok(())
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
        .iter()
        .map(|winner| (winner.version, winner.log_path.file_meta().location.clone()))
        .collect();
    let expected: Vec<_> = (1..=2)
        .map(|version| (version, url.join(&format!("_delta_log/{version:020}.json"))))
        .map(|(version, location)| (version, location.unwrap()))
        .collect();
    assert_eq!(commits, expected);
    Ok(())
}

#[rstest]
#[case::unsupported(Box::new(ConflictOnlyCommitter), |error: &KernelError| {
    matches!(error, KernelError::Unsupported(message)
        if message.contains("does not support winning commit discovery"))
})]
#[case::io(Box::new(IoErrorListingCommitter), |error: &KernelError| {
    matches!(error, KernelError::IOError(_))
})]
fn get_winning_commits_returns_the_committer_error_unchanged(
    #[case] committer: Box<dyn Committer>,
    #[case] is_expected: fn(&KernelError) -> bool,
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
        write_raw_winners(&url, &[winner], &txn.state.txn_id);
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

    assert!(matches!(result, Err(KernelError::Cancelled)), "{result:?}");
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
fn assert_landed_error(error: KernelError, staged_more: bool) {
    match (error, staged_more) {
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
        matches!(&result, Err(KernelError::AlreadyCommitted { version: 0 })),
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
    let add = nullable_add_files(&["extra.parquet"]);
    txn.add_files(Box::new(ArrowEngineData::new(add)));
    Ok(txn)
})]
#[case::remove_files("table-without-dv-small", |engine: &dyn Engine, mut txn: Transaction| {
    let snapshot = txn.state.read_snapshot_opt.clone().unwrap();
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
            Err(KernelError::AmbiguousLandedAttempt { version: 1 })
        ),
        "unexpected result: {result:?}"
    );
    assert_result_error_with_message(result, "staged after the first commit call");
    Ok(())
}

// === get_rebaseable ===

#[test]
fn get_rebaseable_commits_at_the_version_after_the_last_winner() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let commits = Arc::new(AtomicUsize::new(0));
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(CountingCommitter(commits.clone())),
    )?;
    commit_winner(engine, &url)?;
    commit_winner(engine, &url)?;
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(engine)?;

    let rebased = conflicted.get_rebaseable(engine, &winners)?;

    assert_eq!(rebased.read_snapshot()?.version(), 2);
    let committed = rebased.commit(engine)?.unwrap_committed();
    assert_eq!(committed.commit_version(), 3);
    assert_eq!(commits.load(Ordering::SeqCst), 2);
    Ok(())
}

#[rstest]
#[case::blind_append(true, true)]
#[case::no_data_change(false, false)]
fn get_rebaseable_carries_the_settings_and_drops_the_staged_changes(
    #[case] data_change: bool,
    #[case] blind_append: bool,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let operation = UpdateTableOperation::Custom("vendor.write".to_string());
    let mut builder = latest_snapshot(engine, &url)?
        .update_table(operation, "test-engine", data_change)
        .with_operation_parameters([("mode", Some("Append"))])
        .with_operation_metrics([("numFiles", Some("1"))])
        .with_correlation_id("correlation")
        .with_transaction_id("app", 7)
        .without_dedup_validation();
    if blind_append {
        builder = builder.with_blind_append();
    }
    let mut txn = builder.build(engine, Box::new(FileSystemCommitter::new()))?;
    remove_all_files(engine, &mut txn)?;
    let old = &txn.state;
    let old_timestamp = old.commit_timestamp;
    let expected = (
        old.operation.clone(),
        old.operation_parameters.clone(),
        old.engine_info.clone(),
        old.txn_id.clone(),
        old.operation_id,
        old.correlation_id.clone(),
    );
    commit_winner(engine, &url)?;
    std::thread::sleep(std::time::Duration::from_millis(2));
    let conflicted = txn.into_conflicted(1);
    let winners = conflicted.get_winning_commits(engine)?;

    let rebased = conflicted.get_rebaseable(engine, &winners)?;

    let new = &rebased.state;
    let carried = (
        new.operation.clone(),
        new.operation_parameters.clone(),
        new.engine_info.clone(),
        new.txn_id.clone(),
        new.operation_id,
        new.correlation_id.clone(),
    );
    assert_eq!(carried, expected);
    assert!(new.commit_timestamp > old_timestamp);
    assert_eq!(new.data_change, data_change);
    assert_eq!(new.is_blind_append, blind_append);
    let expected_scope = if blind_append {
        ReadScope::Nothing
    } else {
        ReadScope::WholeTable
    };
    assert_eq!(new.reads.scope(), &expected_scope);
    assert!(new.skip_dedup_validation);
    assert!(new.row_tracking_preservation_acknowledged);
    assert!(new.operation_metrics.is_none());
    assert!(new.set_transactions.is_empty());
    assert!(!rebased.staged_data_changes.has_removes());
    Ok(())
}

#[test]
fn get_rebaseable_drops_the_domain_metadata_changes() -> Result<()> {
    let (url, _tempdir) = copy_test_table("crc-full")?;
    let engine = SyncEngine::new();
    let txn = latest_snapshot(&engine, &url)?
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_domain_metadata("app.added", "configuration")
        .with_domain_metadata_removed("app.removed")
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    assert_eq!(txn.state.user_domain_metadata_additions.len(), 1);
    assert_eq!(txn.state.user_domain_removals, ["app.removed"]);
    commit_winner(&engine, &url)?;
    let conflicted = txn.into_conflicted(1);
    let winners = conflicted.get_winning_commits(&engine)?;

    let rebased = conflicted.get_rebaseable(&engine, &winners)?;

    assert!(rebased.state.user_domain_metadata_additions.is_empty());
    assert!(rebased.state.user_domain_removals.is_empty());
    Ok(())
}

#[rstest]
#[case::no_rule_change(None, true)]
#[case::metadata_change(Some(write_append_only_winner as fn(&Url)), false)]
#[case::protocol_change(Some(write_protocol_only_winner as fn(&Url)), false)]
fn get_rebaseable_keeps_the_rule_acknowledgements_only_if_metadata_and_protocol_are_unchanged(
    #[case] write_raw_winner: Option<fn(&Url)>,
    #[case] kept: bool,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let mut txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    txn.ack_column_defaults();
    txn.ack_generated_columns();
    txn.ack_row_tracking_preservation();
    #[cfg(feature = "check-constraints-in-dev")]
    txn.ack_check_constraints();
    match write_raw_winner {
        Some(write_raw_winner) => write_raw_winner(&url),
        None => _ = commit_winner(engine, &url)?,
    }
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(engine)?;

    let rebased = conflicted.get_rebaseable(engine, &winners)?;

    assert_eq!(rebased.state.column_defaults_acknowledged, kept);
    assert_eq!(rebased.state.generated_columns_acknowledged, kept);
    assert_eq!(rebased.state.row_tracking_preservation_acknowledged, kept);
    #[cfg(feature = "check-constraints-in-dev")]
    assert_eq!(rebased.state.check_constraints_acknowledged, kept);
    Ok(())
}

#[rstest]
#[case::no_rule_change(None)]
#[case::metadata_change(Some(write_append_only_winner as fn(&Url)))]
#[case::protocol_change(Some(write_protocol_only_winner as fn(&Url)))]
fn get_rebaseable_keeps_a_schema_change_only_if_metadata_and_protocol_are_unchanged(
    #[case] write_raw_winner: Option<fn(&Url)>,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = latest_snapshot(engine, &url)?
        .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
        .add_column(StructField::nullable("extra", DataType::INTEGER))
        .build(engine, Box::new(FileSystemCommitter::new()))?;
    match write_raw_winner {
        Some(write_raw_winner) => write_raw_winner(&url),
        None => _ = commit_winner(engine, &url)?,
    }
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(engine)?;

    let result = conflicted.get_rebaseable(engine, &winners);

    if write_raw_winner.is_some() {
        assert!(
            matches!(
                &result,
                Err(crate::Error::Kernel(KernelError::Unsupported(_)))
            ),
            "unexpected result: {result:?}"
        );
        assert_result_error_with_message(result, "cannot apply a schema or protocol change");
        return Ok(());
    }
    let mut rebased = result?;
    assert!(rebased.state.should_emit_metadata);
    let schema = rebased.state.effective_table_config.logical_schema();
    assert!(schema.field("extra").is_some());
    // The pre-commit checks run again on the rebased transaction.
    remove_all_files(engine, &mut rebased)?;
    let result = rebased.commit(engine);
    assert_result_error_with_message(result, "ALTER TABLE cannot include data-file actions");
    Ok(())
}

#[test]
fn get_rebaseable_refuses_a_winner_with_an_unsupported_writer_feature() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    let protocol = serde_json::json!({ "protocol": {
        "minReaderVersion": 1,
        "minWriterVersion": 7,
        "writerFeatures": ["appendOnly", "invariants", "vendor.unknownWriterFeature"]
    }})
    .to_string();
    write_raw_winners(&url, &[vec![protocol.as_str()]], "");
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(engine)?;

    let result = conflicted.get_rebaseable(engine, &winners);

    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::Unsupported(_)))
        ),
        "unexpected result: {result:?}"
    );
    Ok(())
}

#[rstest]
fn get_rebaseable_fails_when_an_attempt_landed(
    #[values(false, true)] staged_more: bool,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let conflicted = landed_conflict(engine, &url, staged_more)?;
    // `get_winning_commits` refuses the landed attempt, so list the winners directly.
    let winners = FileSystemCommitter::new().get_winning_commits(engine, &url, 1)?;

    let result = conflicted.get_rebaseable(engine, &winners);

    let Err(crate::Error::Kernel(error)) = result else {
        panic!("expected a kernel error");
    };
    assert_landed_error(error, staged_more);
    Ok(())
}

/// The first attempt passes the append-only check on its read snapshot. The rebased commit runs
/// the check again on the winner's metadata.
#[test]
fn get_rebaseable_commit_reruns_the_pre_commit_checks_on_the_new_snapshot() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let mut txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    remove_all_files(engine, &mut txn)?;
    write_append_only_winner(&url);
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(engine)?;
    let mut rebased = conflicted.get_rebaseable(engine, &winners)?;
    remove_all_files(engine, &mut rebased)?;

    let result = rebased.commit(engine);

    assert_result_error_with_message(result, "Append-only tables cannot remove files");
    Ok(())
}

// === winner_changes ===

/// Conflicts a write on the table at `url` with raw winners from version 1, and lists their
/// changes.
fn raw_winner_changes(
    engine: &dyn Engine,
    url: &Url,
    winners: &[Vec<&str>],
) -> Result<Vec<KernelResult<WinnerChanges>>> {
    let snapshot = latest_snapshot(engine, url)?;
    let txn = write_txn(engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
    write_raw_winners(url, winners, "");
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(engine)?;
    Ok(conflicted.winner_changes(engine, &winners)?.collect())
}

/// A file change for the file `name` under the table directory.
fn file_change(
    url: &Url,
    kind: FileChangeKind,
    name: &str,
    data_change: bool,
    partition_values: Option<&[(&str, Scalar)]>,
) -> FileChange {
    let path = Url::from_file_path(url.to_file_path().unwrap().join(name)).unwrap();
    let partition_values = partition_values.map(|values| {
        values
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    });
    FileChange {
        kind,
        data_change,
        file: FileEntry {
            path,
            partition_values,
        },
    }
}

const ADD_A: &str = r#"{"add":{"path":"a.parquet","partitionValues":{},"dataChange":true}}"#;
const REMOVE_A: &str = r#"{"remove":{"path":"a.parquet","partitionValues":{},"dataChange":true}}"#;
const ADD_A_WITH_DV: &str =
    r#"{"add":{"path":"a.parquet","partitionValues":{},"dataChange":true,"deletionVector":{}}}"#;
const ADD_ENCODED: &str =
    r#"{"add":{"path":"a%20b.parquet","partitionValues":{},"dataChange":false}}"#;
const METADATA: &str = r#"{"metaData":{"id":"other"}}"#;
const BLIND_APPEND_INFO: &str = r#"{"commitInfo":{"operation":"WRITE","isBlindAppend":true}}"#;
const DELETE_INFO: &str = r#"{"commitInfo":{"operation":"DELETE"}}"#;

#[rstest]
#[case::metadata_protocol_txn_and_domains(
    vec![vec![
        METADATA,
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        r#"{"txn":{"appId":"app","version":3}}"#,
        r#"{"domainMetadata":{"domain":"app.added","configuration":"{}","removed":false}}"#,
        r#"{"domainMetadata":{"domain":"app.removed","configuration":"","removed":true}}"#,
    ]],
    |_: &Url| vec![Ok(WinnerChanges {
        changes_metadata: true,
        changes_protocol: true,
        app_ids: vec!["app".to_string()],
        domains: vec![
            DomainChange { domain: "app.added".to_string(), removed: false },
            DomainChange { domain: "app.removed".to_string(), removed: true },
        ],
        ..WinnerChanges::new(1)
    })]
)]
#[case::dv_update_and_unknown_partition_values(
    vec![
        vec![REMOVE_A, ADD_A_WITH_DV, r#"{"remove":{"path":"b.parquet","dataChange":true}}"#],
        vec![METADATA],
        vec![ADD_A],
    ],
    |url: &Url| {
        let add = file_change(url, Add, "a.parquet", true, None);
        vec![
            Ok(WinnerChanges {
                files: vec![
                    file_change(url, Remove, "a.parquet", true, Some(&[])),
                    file_change(url, Add, "a.parquet", true, Some(&[])),
                    file_change(url, Remove, "b.parquet", true, None),
                ],
                ..WinnerChanges::new(1)
            }),
            Ok(WinnerChanges { changes_metadata: true, ..WinnerChanges::new(2) }),
            Ok(WinnerChanges { files: vec![add], ..WinnerChanges::new(3) }),
        ]
    }
)]
#[case::unknown_partition_values_after_a_protocol_change(
    vec![vec![r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#], vec![ADD_A]],
    |url: &Url| vec![
        Ok(WinnerChanges { changes_protocol: true, ..WinnerChanges::new(1) }),
        Ok(WinnerChanges {
            files: vec![file_change(url, Add, "a.parquet", true, None)],
            ..WinnerChanges::new(2)
        }),
    ]
)]
#[case::blind_append_with_an_encoded_path(
    vec![vec![BLIND_APPEND_INFO, ADD_ENCODED]],
    |url: &Url| vec![
        Ok(WinnerChanges {
            operation: Some("WRITE".to_string()),
            is_blind_append: true,
            files: vec![file_change(url, Add, "a b.parquet", false, Some(&[]))],
            ..WinnerChanges::new(1)
        }),
    ]
)]
#[case::two_commit_infos(
    vec![vec![r#"{"commitInfo":{}}"#, DELETE_INFO]],
    |_: &Url| vec![Err("more than one commitInfo action")]
)]
fn winner_changes_reads_one_winner_per_item(
    #[case] winners: Vec<Vec<&str>>,
    #[case] expected: fn(&Url) -> Vec<KernelResult<WinnerChanges, &'static str>>,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;

    let changes = raw_winner_changes(engine.as_ref(), &url, &winners)?;

    let expected = expected(&url);
    assert_eq!(changes.len(), expected.len());
    for (actual, expected) in changes.into_iter().zip(expected) {
        match expected {
            Ok(expected) => assert_eq!(actual?, expected),
            Err(message) => assert_result_error_with_message(actual, message),
        }
    }
    Ok(())
}

/// Creates a table partitioned by the `INTEGER` column `id` and the `STRING` column `name`.
fn create_partitioned_table(
    engine: &dyn Engine,
    column_mapping: &str,
) -> Result<(Url, TempDir, SnapshotRef)> {
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = Url::from_directory_path(tempdir.path()).unwrap();
    let schema =
        schema_ref! { nullable "id": INTEGER, nullable "name": STRING, nullable "v": LONG };
    let snapshot = create_table(url.as_str(), schema, "test-engine", true)
        .with_table_properties([(COLUMN_MAPPING_MODE, column_mapping)])
        .with_data_layout(DataLayout::partitioned(["id", "name"]))
        .build(engine, Box::new(FileSystemCommitter::new()))?
        .commit(engine)?
        .unwrap_post_commit_snapshot();
    Ok((url, tempdir, snapshot))
}

#[rstest]
fn winner_changes_parses_the_partition_values_by_logical_name(
    #[values("none", "name")] column_mapping: &str,
) -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir, snapshot) = create_partitioned_table(&engine, column_mapping)?;
    let mut physical = snapshot.table_configuration().physical_partition_columns();
    let (id, name) = (physical.next().unwrap(), physical.next().unwrap());
    assert_eq!(id == "id", column_mapping == "none");
    let add = serde_json::json!({ "add": {
        "path": "a.parquet", "partitionValues": { &id: "7", &name: "x" }, "dataChange": true,
    }});
    let remove = serde_json::json!({ "remove": {
        "path": "b.parquet", "partitionValues": { &id: "8", &name: null }, "dataChange": false,
    }});
    // The second winner has a `metaData` action, so Kernel leaves its partition values unparsed.
    let unparsed = serde_json::json!({ "add": {
        "path": "c.parquet", "partitionValues": { &id: "abc" }, "dataChange": true,
    }});
    let first = [add.to_string(), remove.to_string()];
    let second = [unparsed.to_string(), METADATA.to_string()];

    let winners = [&first, &second].map(|actions| actions.iter().map(String::as_str).collect());
    let mut changes = raw_winner_changes(&engine, &url, &winners)?.into_iter();

    let added = [("id", 7.into()), ("name", "x".into())];
    let removed = [("id", 8.into()), ("name", Scalar::Null(DataType::STRING))];
    let files = vec![
        file_change(&url, Add, "a.parquet", true, Some(&added)),
        file_change(&url, Remove, "b.parquet", false, Some(&removed)),
    ];
    assert_eq!(
        changes.next().unwrap()?,
        WinnerChanges {
            files,
            ..WinnerChanges::new(1)
        }
    );
    let unknown = file_change(&url, Add, "c.parquet", true, None);
    let expected = WinnerChanges {
        changes_metadata: true,
        files: vec![unknown],
        ..WinnerChanges::new(2)
    };
    assert_eq!(changes.next().unwrap()?, expected);
    Ok(())
}

#[test]
fn winner_changes_fails_for_a_partition_value_that_does_not_parse() -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir, _) = create_partitioned_table(&engine, "none")?;
    let add = r#"{"add":{"path":"a.parquet","partitionValues":{"id":"abc"},"dataChange":true}}"#;

    let mut changes = raw_winner_changes(&engine, &url, &[vec![add]])?.into_iter();

    let error = changes.next().unwrap().unwrap_err();
    assert!(
        matches!(&error, KernelError::ParseError(raw, data_type)
            if raw == "abc" && *data_type == DataType::INTEGER),
        "unexpected error: {error}"
    );
    Ok(())
}

#[test]
fn winner_changes_rejects_the_winners_of_another_conflict() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let conflict = || -> Result<_> {
        let snapshot = latest_snapshot(engine, &url)?;
        let txn = write_txn(engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
        commit_winner(engine, &url)?;
        Ok(txn.commit(engine)?.unwrap_conflicted())
    };
    let conflicted = conflict()?;
    let later_winners = conflict()?.get_winning_commits(engine)?;

    let error = conflicted.winner_changes(engine, &later_winners).err();

    assert!(
        matches!(error, Some(KernelError::StartVersionNotFound { .. })),
        "unexpected error: {error:?}"
    );
    Ok(())
}

#[test]
fn winner_changes_reads_each_winner_when_the_engine_asks_for_it() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let txn = write_txn(engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
    write_raw_winners(
        &url,
        &[vec![DELETE_INFO], vec![DELETE_INFO], vec![DELETE_INFO]],
        "",
    );
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(engine)?;
    let mut changes = conflicted.winner_changes(engine, &winners)?;

    assert_eq!(changes.next().unwrap()?.version, 1);
    // Kernel reads the second winner only now, and ends after its error.
    write_raw_winners(&url, &[vec![DELETE_INFO], vec!["{not json"]], "");
    assert_result_error_with_message(changes.next().unwrap(), "Json error");
    assert!(changes.next().is_none());
    Ok(())
}

// === txn_facts ===

/// Builds a transaction on `snapshot`, lets `stage` change it, and commits it through a committer
/// that always conflicts.
fn conflict_after(
    engine: &dyn Engine,
    snapshot: &SnapshotRef,
    operation: UpdateTableOperation,
    data_change: bool,
    stage: impl FnOnce(&dyn Engine, Transaction) -> Result<Transaction>,
) -> Result<ConflictedTransaction> {
    let txn = snapshot
        .clone()
        .update_table(operation, "test-engine", data_change)
        .build(engine, Box::new(ConflictOnlyCommitter))?;
    let txn = stage(engine, txn)?;
    Ok(txn.commit(engine)?.unwrap_conflicted())
}

#[test]
fn txn_facts_of_a_write_without_staged_changes() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let conflicted = conflict_after(
        engine,
        &snapshot,
        UpdateTableOperation::Write,
        true,
        |_, txn| Ok(txn),
    )?;

    let facts = conflicted.txn_facts()?;

    assert_eq!(
        facts,
        TxnFacts {
            read_version: 0,
            isolation_level: IsolationLevel::Serializable,
            is_manifest_commit: false,
            has_data_change: false,
            operation: UpdateTableOperation::Write,
            changes_metadata: false,
            has_other_actions: false,
            rewrites_files: false,
            written_domains: vec![],
            written_app_ids: vec![],
        }
    );
    Ok(())
}

#[rstest]
#[case::unset(None, Ok(IsolationLevel::Serializable))]
#[case::write_serializable(Some("WriteSerializable"), Ok(IsolationLevel::WriteSerializable))]
#[case::camel_case_snapshot_isolation(
    Some("snapshotIsolation"),
    Ok(IsolationLevel::SnapshotIsolation)
)]
#[case::unknown_value(Some("ReadCommitted"), Err("Unknown value 'ReadCommitted'"))]
fn txn_facts_reads_the_table_isolation_level(
    #[case] level: Option<&str>,
    #[case] expected: std::result::Result<IsolationLevel, &str>,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    if let Some(level) = level {
        write_isolation_level_winner(&url, level);
    }
    let snapshot = latest_snapshot(engine, &url)?;
    let conflicted = conflict_after(
        engine,
        &snapshot,
        UpdateTableOperation::Write,
        true,
        |_, txn| Ok(txn),
    )?;

    let facts = conflicted.txn_facts();

    match expected {
        Ok(expected) => assert_eq!(facts?.isolation_level, expected),
        Err(message) => assert_result_error_with_message(facts, message),
    }
    Ok(())
}

#[rstest]
#[case::reorg(UpdateTableOperation::Reorg)]
#[case::custom(UpdateTableOperation::Custom("CUSTOM OPERATION".to_string()))]
fn txn_facts_reports_the_operation(#[case] operation: UpdateTableOperation) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let conflicted = conflict_after(engine, &snapshot, operation.clone(), true, |_, txn| Ok(txn))?;

    assert_eq!(conflicted.txn_facts()?.operation, operation);
    Ok(())
}

#[rstest]
fn txn_facts_derives_the_data_change_and_rewrite_flags_from_the_staged_removes(
    #[values(true, false)] data_change: bool,
    #[values(true, false)] remove: bool,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let conflicted = conflict_after(
        engine,
        &snapshot,
        UpdateTableOperation::Write,
        data_change,
        |engine, mut txn| {
            if remove {
                remove_all_files(engine, &mut txn)?;
            }
            Ok(txn)
        },
    )?;

    let facts = conflicted.txn_facts()?;

    assert_eq!(facts.has_data_change, data_change && remove);
    assert_eq!(facts.rewrites_files, remove);
    assert_eq!(conflicted.staged_remove_files().is_empty(), !remove);
    Ok(())
}

#[test]
fn txn_facts_derives_a_data_change_from_a_staged_add() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let conflicted = conflict_after(
        engine,
        &snapshot,
        UpdateTableOperation::Write,
        true,
        |_, mut txn| {
            let add = nullable_add_files(&["extra.parquet"]);
            txn.add_files(Box::new(ArrowEngineData::new(add)));
            Ok(txn)
        },
    )?;

    let facts = conflicted.txn_facts()?;

    assert!(facts.has_data_change);
    assert!(!facts.rewrites_files);
    assert!(conflicted.staged_remove_files().is_empty());
    Ok(())
}

/// Stages a deletion-vector update of the first file of the read snapshot of `txn`.
fn update_first_dv(engine: &dyn Engine, txn: &mut Transaction) -> Result<()> {
    let snapshot = txn.read_snapshot()?.clone();
    let scan = snapshot.scan_builder().build()?;
    let mut paths = Vec::new();
    for metadata in scan.scan_metadata(engine)? {
        paths = metadata?.visit_scan_files(paths, |paths: &mut Vec<String>, file: ScanFile| {
            paths.push(file.path)
        })?;
    }
    let descriptor = DeletionVectorDescriptor {
        storage_type: DeletionVectorStorageType::PersistedRelative,
        path_or_inline_dv: "dv-new.bin".into(),
        offset: Some(0),
        size_in_bytes: 1,
        cardinality: 1,
    };
    txn.update_deletion_vectors(
        HashMap::from([(paths[0].clone(), descriptor)]),
        Transaction::scan_metadata_to_engine_data(scan.scan_metadata(engine)?),
    )?;
    Ok(())
}

#[rstest]
fn txn_facts_derives_a_data_change_from_a_dv_update(
    #[values(true, false)] data_change: bool,
) -> Result<()> {
    let (url, _tempdir) = copy_test_table("table-with-dv-small")?;
    let engine = SyncEngine::new();
    let snapshot = latest_snapshot(&engine, &url)?;
    let conflicted = conflict_after(
        &engine,
        &snapshot,
        UpdateTableOperation::Write,
        data_change,
        |engine, mut txn| {
            update_first_dv(engine, &mut txn)?;
            Ok(txn)
        },
    )?;

    let facts = conflicted.txn_facts()?;

    assert_eq!(facts.has_data_change, data_change);
    assert!(facts.rewrites_files);
    assert!(conflicted.staged_remove_files().is_empty());
    assert!(!conflicted.staged_dv_update_files().is_empty());
    Ok(())
}

#[test]
fn txn_facts_ignores_a_dv_input_that_matches_no_file() -> Result<()> {
    let (url, _tempdir) = copy_test_table("table-with-dv-small")?;
    let engine = SyncEngine::new();
    let snapshot = latest_snapshot(&engine, &url)?;
    let conflicted = conflict_after(
        &engine,
        &snapshot,
        UpdateTableOperation::Write,
        true,
        |engine, mut txn| {
            let scan = txn.read_snapshot()?.clone().scan_builder().build()?;
            txn.update_deletion_vectors(
                HashMap::new(),
                Transaction::scan_metadata_to_engine_data(scan.scan_metadata(engine)?),
            )?;
            Ok(txn)
        },
    )?;

    let facts = conflicted.txn_facts()?;

    assert!(!facts.has_data_change);
    assert!(!facts.rewrites_files);
    Ok(())
}

#[test]
fn txn_facts_ignores_a_remove_batch_with_no_selected_rows() -> Result<()> {
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let engine = SyncEngine::new();
    let snapshot = latest_snapshot(&engine, &url)?;
    let conflicted = conflict_after(
        &engine,
        &snapshot,
        UpdateTableOperation::Write,
        true,
        |engine, mut txn| {
            let scan = txn.read_snapshot()?.clone().scan_builder().build()?;
            for metadata in scan.scan_metadata(engine)? {
                let (data, _) = metadata?.scan_files.into_parts();
                let rows = data.len();
                txn.remove_files(FilteredEngineData::try_new(data, vec![false; rows])?);
            }
            Ok(txn)
        },
    )?;

    let facts = conflicted.txn_facts()?;

    assert!(!facts.rewrites_files);
    assert!(!facts.has_data_change);
    Ok(())
}

#[test]
fn txn_facts_reports_a_schema_change_as_a_metadata_change() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let mut txn = latest_snapshot(engine, &url)?
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .with_schema_changes([SchemaOperation::add_column(
            None,
            StructField::nullable("new_column", DataType::STRING),
        )])?
        .build(engine, Box::new(ConflictOnlyCommitter))?;
    txn.ack_column_defaults();
    txn.ack_row_tracking_preservation();
    let conflicted = txn.commit(engine)?.unwrap_conflicted();

    assert!(conflicted.txn_facts()?.changes_metadata);
    Ok(())
}

#[test]
fn txn_facts_reports_the_app_ids_of_the_txn_actions_as_other_actions() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let conflicted = conflict_after(
        engine,
        &snapshot,
        UpdateTableOperation::Write,
        true,
        |_, txn| Ok(txn.with_transaction_id("app".to_string(), 1)),
    )?;

    let facts = conflicted.txn_facts()?;

    assert_eq!(facts.written_app_ids, vec!["app".to_string()]);
    assert!(facts.has_other_actions);
    Ok(())
}

#[test]
fn txn_facts_lists_the_added_and_the_removed_domains() -> Result<()> {
    let (url, _tempdir) = copy_test_table("crc-full")?;
    let engine = SyncEngine::new();
    let snapshot = latest_snapshot(&engine, &url)?;
    let conflicted = conflict_after(
        &engine,
        &snapshot,
        UpdateTableOperation::Write,
        true,
        |_, txn| {
            Ok(txn
                .with_domain_metadata("app.added".to_string(), "configuration".to_string())
                .with_domain_metadata_removed("app.removed".to_string()))
        },
    )?;

    let mut domains = conflicted.txn_facts()?.written_domains;
    domains.sort();
    assert_eq!(domains, ["app.added", "app.removed"]);
    Ok(())
}

// === reads ===

/// A `Files` read of one file of an unpartitioned table at `snapshot`, with the default timestamp
/// options.
fn files_read(snapshot: &SnapshotRef) -> ReadScope {
    ReadScope::Files(ReadFiles::new(
        vec!["part-a.parquet".to_string()],
        schema_ref! {},
        snapshot.version(),
        snapshot.table_root().clone(),
    ))
}

#[test]
fn reads_default_to_the_whole_table_without_app_ids() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let conflicted = conflict_after(
        engine,
        &snapshot,
        UpdateTableOperation::Write,
        true,
        |_, txn| Ok(txn),
    )?;

    assert_eq!(*conflicted.reads(), Reads::default());
    Ok(())
}

#[test]
fn set_reads_replaces_the_default_reads() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let reads = Reads::new(files_read(&snapshot)).with_app_ids(["app"]);
    let conflicted = conflict_after(
        engine,
        &snapshot,
        UpdateTableOperation::Write,
        true,
        |_, mut txn| {
            txn.set_reads(reads.clone())?;
            Ok(txn)
        },
    )?;

    assert_eq!(*conflicted.reads(), reads);
    Ok(())
}

#[test]
fn get_rebaseable_resets_the_reads_to_the_default() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let reads = Reads::new(files_read(&snapshot)).with_app_ids(["app"]);
    let mut txn = write_txn(engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
    txn.set_reads(reads.clone())?;
    commit_winner(engine, &url)?;
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(engine)?;

    let rebased = conflicted.get_rebaseable(engine, &winners)?;

    assert_eq!(rebased.state.reads, Reads::default());
    Ok(())
}

// === reads at commit ===

/// Reads the files of a scan of `snapshot` that uses `predicate`, with no returned paths.
fn read_files_of_scan(
    snapshot: &SnapshotRef,
    predicate: Option<PredicateRef>,
) -> Result<ReadFiles> {
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(predicate)
        .build()?;
    Ok(ReadFiles::from_scan(&scan, vec![])?)
}

#[test]
fn commit_accepts_files_read_from_a_scan_of_the_read_snapshot() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let files = read_files_of_scan(&snapshot, None)?;
    let mut txn = write_txn(engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
    txn.set_reads(Reads::new(ReadScope::Files(files)))?;
    txn.commit(engine)?.unwrap_committed();
    Ok(())
}

#[test]
fn set_reads_rejects_files_read_from_a_scan_of_another_snapshot() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let files = read_files_of_scan(&latest_snapshot(engine, &url)?, None)?;
    commit_winner(engine, &url)?;
    let mut txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    assert_result_error_with_message(
        txn.set_reads(Reads::new(ReadScope::Files(files))),
        "a scan of version 0",
    );
    Ok(())
}

#[rstest]
#[case::schema_of_the_table(
    schema_ref! { nullable "id": INTEGER, nullable "name": STRING },
    Ok(())
)]
#[case::read_schema_lacks_a_table_column(
    schema_ref! { nullable "id": INTEGER },
    Err("partition columns of the read files do not match")
)]
#[case::column_of_another_type(
    schema_ref! { nullable "id": STRING, nullable "name": STRING },
    Err("partition columns of the read files do not match")
)]
fn set_reads_checks_the_partition_schema_of_the_read_files(
    #[case] schema: SchemaRef,
    #[case] expected: std::result::Result<(), &str>,
) -> Result<()> {
    let engine = SyncEngine::new();
    let (_url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
    let mut txn = write_txn(&engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
    let files = ReadFiles::new(
        vec![],
        schema,
        snapshot.version(),
        snapshot.table_root().clone(),
    );
    let result = txn.set_reads(Reads::new(ReadScope::Files(files)));
    match expected {
        Ok(()) => {
            result?;
            txn.commit(&engine)?.unwrap_committed();
        }
        Err(message) => assert_result_error_with_message(result, message),
    }
    Ok(())
}

/// The `path` of each file that a scan of `snapshot` returns.
fn scan_paths(engine: &dyn Engine, snapshot: &SnapshotRef) -> Result<Vec<String>> {
    let mut paths = Vec::new();
    for metadata in snapshot
        .clone()
        .scan_builder()
        .build()?
        .scan_metadata(engine)?
    {
        paths = metadata?.visit_scan_files(paths, |paths: &mut Vec<String>, file: ScanFile| {
            paths.push(file.path)
        })?;
    }
    Ok(paths)
}

#[rstest]
#[case::empty_read_list(false, Some("don't include it"))]
#[case::read_list_holds_the_scan_paths(true, None)]
fn commit_checks_that_each_removed_file_is_in_the_read_files(
    #[case] declare_scan_paths: bool,
    #[case] expected_error: Option<&str>,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let snapshot = latest_snapshot(engine, &url)?;
    let read_paths = if declare_scan_paths {
        scan_paths(engine, &snapshot)?
    } else {
        vec![]
    };
    let scan = snapshot.clone().scan_builder().build()?;
    let files = ReadFiles::from_scan(&scan, read_paths)?;
    let mut txn = write_txn(engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
    remove_all_files(engine, &mut txn)?;
    txn.set_reads(Reads::new(ReadScope::Files(files)))?;
    let result = txn.commit(engine);
    match expected_error {
        None => {
            result?.unwrap_committed();
        }
        Some(message) => assert_result_error_with_message(result, message),
    }
    Ok(())
}

#[rstest]
#[case::empty_read_list(false, Some("don't include it"))]
#[case::read_list_holds_the_scan_paths(true, None)]
fn commit_checks_that_each_dv_updated_file_is_in_the_read_files(
    #[case] declare_scan_paths: bool,
    #[case] expected_error: Option<&str>,
) -> Result<()> {
    let (url, _tempdir) = copy_test_table("table-with-dv-small")?;
    let engine = SyncEngine::new();
    let snapshot = latest_snapshot(&engine, &url)?;
    let read_paths = if declare_scan_paths {
        scan_paths(&engine, &snapshot)?
    } else {
        vec![]
    };
    let scan = snapshot.clone().scan_builder().build()?;
    let files = ReadFiles::from_scan(&scan, read_paths)?;
    let scan_files = scan
        .scan_metadata(&engine)?
        .map(|metadata| metadata.map(|metadata| metadata.scan_files))
        .collect::<KernelResult<Vec<_>>>()?;
    let path = scan_paths(&engine, &snapshot)?[0].clone();
    let descriptor = DeletionVectorDescriptor {
        storage_type: DeletionVectorStorageType::PersistedRelative,
        path_or_inline_dv: "dv-new.bin".into(),
        offset: Some(0),
        size_in_bytes: 1,
        cardinality: 1,
    };
    let mut txn = write_txn(&engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
    txn.update_deletion_vectors(
        HashMap::from([(path, descriptor)]),
        scan_files.into_iter().map(Ok),
    )?;
    txn.set_reads(Reads::new(ReadScope::Files(files)))?;
    let result = txn.commit(&engine);
    match expected_error {
        None => {
            result?.unwrap_committed();
        }
        Some(message) => assert_result_error_with_message(result, message),
    }
    Ok(())
}

#[test]
fn commit_ignores_the_unselected_rows_of_a_remove_batch() -> Result<()> {
    let (url, _tempdir) = copy_test_table("basic_partitioned")?;
    let engine = SyncEngine::new();
    let snapshot = latest_snapshot(&engine, &url)?;
    let paths = scan_paths(&engine, &snapshot)?;
    let scan = snapshot.clone().scan_builder().build()?;
    let mut metadata = scan.scan_metadata(&engine)?;
    let (data, _) = metadata.next().unwrap()?.scan_files.into_parts();
    assert!(data.len() >= 2, "the first batch needs an unselected row");
    // Only the first file is removed. Its path is the only read path, so the other rows of the
    // batch must be skipped by the check.
    let selection = (0..data.len()).map(|row| row == 0).collect();
    let mut txn = write_txn(&engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
    txn.ack_row_tracking_preservation();
    txn.remove_files(FilteredEngineData::try_new(data, selection)?);
    let files = ReadFiles::from_scan(&scan, vec![paths[0].clone()])?;
    txn.set_reads(Reads::new(ReadScope::Files(files)))?;
    txn.commit(&engine)?.unwrap_committed();
    Ok(())
}

#[rstest]
#[case::removes_files(false)]
#[case::updates_a_deletion_vector(true)]
fn commit_rejects_a_nothing_scope_on_a_transaction_that_rewrites_files(
    #[case] update_deletion_vector: bool,
) -> Result<()> {
    let (url, _tempdir) = copy_test_table("table-with-dv-small")?;
    let engine = SyncEngine::new();
    let snapshot = latest_snapshot(&engine, &url)?;
    let mut txn = write_txn(&engine, &snapshot, Box::new(FileSystemCommitter::new()))?;
    if update_deletion_vector {
        let scan_files = snapshot
            .clone()
            .scan_builder()
            .build()?
            .scan_metadata(&engine)?
            .map(|metadata| metadata.map(|metadata| metadata.scan_files))
            .collect::<KernelResult<Vec<_>>>()?;
        let path = scan_paths(&engine, &snapshot)?[0].clone();
        let descriptor = DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedRelative,
            path_or_inline_dv: "dv-new.bin".into(),
            offset: Some(0),
            size_in_bytes: 1,
            cardinality: 1,
        };
        txn.update_deletion_vectors(
            HashMap::from([(path, descriptor)]),
            scan_files.into_iter().map(Ok),
        )?;
    } else {
        remove_all_files(&engine, &mut txn)?;
    }
    txn.set_reads(Reads::new(ReadScope::Nothing))?;
    assert_result_error_with_message(txn.commit(&engine), "must declare the files that it read");
    Ok(())
}

#[test]
fn set_reads_rejects_files_read_from_a_scan_of_another_table() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let (_other_engine, other_url, _other_tempdir) = setup_table()?;
    let files = read_files_of_scan(&latest_snapshot(engine, &other_url)?, None)?;
    let mut txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    assert_result_error_with_message(
        txn.set_reads(Reads::new(ReadScope::Files(files))),
        "a scan of version 0",
    );
    Ok(())
}

/// Reports a conflict one version after the attempted version, and writes nothing.
struct ReportsVersionAfterAttempt;

impl Committer for ReportsVersionAfterAttempt {
    fn commit(
        &self,
        _engine: &dyn Engine,
        _actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        Ok(CommitResponse::Conflict {
            version: commit_metadata.version() + 1,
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

#[test]
fn reported_version_after_the_attempt_does_not_move_the_conflict_version() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, &url)?,
        Box::new(ReportsVersionAfterAttempt),
    )?;
    let conflicted = txn.commit(engine)?.unwrap_conflicted();
    assert_eq!(conflicted.conflict_version(), 1);
    Ok(())
}

// === ReadFiles::from_scan ===

fn id_eq() -> Predicate {
    Expression::column(["id"]).eq(lit(1))
}

fn name_eq() -> Predicate {
    Expression::column(["name"]).eq(lit("x"))
}

fn v_eq() -> Predicate {
    Expression::column(["v"]).eq(lit(2i64))
}

#[rstest]
#[case::partition_conjunct_of_an_and_keeps_it(Predicate::and(id_eq(), v_eq()), Some(id_eq()))]
#[case::or_with_a_data_column_is_dropped(Predicate::or(id_eq(), v_eq()), None)]
#[case::not_of_a_data_column_is_dropped(Predicate::not(v_eq()), None)]
#[case::nested_and_keeps_every_partition_conjunct(
    Predicate::and(id_eq(), Predicate::and(name_eq(), v_eq())),
    Some(Predicate::and_from([id_eq(), name_eq()])),
)]
#[case::data_predicate_has_no_partition_conjunct(v_eq(), None)]
fn from_scan_keeps_only_the_partition_conjuncts(
    #[case] predicate: Predicate,
    #[case] expected: Option<Predicate>,
) -> Result<()> {
    let (_url, _tempdir, snapshot) = create_partitioned_table(&SyncEngine::new(), "none")?;
    let files = read_files_of_scan(&snapshot, Some(Arc::new(predicate)))?;
    assert_eq!(
        files.partition_predicate().map(|p| p.as_ref().clone()),
        expected
    );
    Ok(())
}

#[test]
fn from_scan_of_an_unpartitioned_table_has_no_partition_predicate() -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let snapshot = latest_snapshot(engine.as_ref(), &url)?;
    let predicate = Expression::column(["value"]).eq(lit(1));
    let files = read_files_of_scan(&snapshot, Some(Arc::new(predicate)))?;
    assert_eq!(files.partition_predicate(), None);
    Ok(())
}

#[test]
fn from_scan_keeps_the_partition_timezone_of_the_scan() -> Result<()> {
    let (_url, _tempdir, snapshot) = create_partitioned_table(&SyncEngine::new(), "none")?;
    let options =
        PartitionValuesOptions::string_map_only().with_timestamp_timezone("America/Los_Angeles");
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_partition_values(options)
        .build()?;
    let files = ReadFiles::from_scan(&scan, vec![])?;
    assert_eq!(
        files.map_to_struct_options(),
        &MapToStructOptions::default().with_timestamp_timezone("America/Los_Angeles"),
    );
    Ok(())
}
