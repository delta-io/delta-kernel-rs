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

/// Writes the first commit with a [`FileSystemCommitter`], and then loses its response: it reports
/// an IO error with `io_error`, and a conflict at the commit's version otherwise.
struct LoseFirstCommitCommitter {
    io_error: bool,
    lost: std::cell::Cell<bool>,
}

impl Committer for LoseFirstCommitCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let version = commit_metadata.version();
        let response = FileSystemCommitter::new().commit(engine, actions, commit_metadata)?;
        if self.lost.replace(true) {
            return Ok(response);
        }
        match self.io_error {
            true => Err(KernelError::IOError(std::io::Error::other("lost response"))),
            false => Ok(CommitResponse::Conflict { version }),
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

/// An attempt lands at version 1, and its response is lost. With `staged_more`, the response is an
/// IO error, and a `txn` ID is staged before the retry.
#[rstest]
fn get_winning_commits_refuses_a_landed_attempt(
    #[values(false, true)] staged_more: bool,
) -> Result<()> {
    let (engine, url, _tempdir) = setup_table()?;
    let engine = engine.as_ref();
    let committer = Box::new(LoseFirstCommitCommitter {
        io_error: staged_more,
        lost: false.into(),
    });
    let mut txn = write_txn(engine, &latest_snapshot(engine, &url)?, committer)?;
    if staged_more {
        let CommitResult::Retryable(retryable) = txn.commit(engine)? else {
            panic!("expected a retryable result");
        };
        txn = retryable
            .transaction
            .with_transaction_id("app".to_string(), 1);
    }
    let conflicted = txn.commit(engine)?.unwrap_conflicted();

    let error = conflicted.get_winning_commits(engine).unwrap_err();

    let error = match error {
        Error::Kernel(error) => error,
        error => panic!("unexpected error: {error}"),
    };
    match (error.without_backtrace(), staged_more) {
        (KernelError::AlreadyCommitted { version: 1 }, false) => {}
        (KernelError::AmbiguousLandedAttempt { version: 1 }, true) => {}
        (error, _) => panic!("unexpected error: {error}"),
    }
    Ok(())
}
