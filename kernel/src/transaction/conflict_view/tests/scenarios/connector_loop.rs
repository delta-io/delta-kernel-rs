//! Connector-loop scenarios of the conflict view.
//!
//! Each test commits T. On `Conflicted`, the loop runs a check over the view. If the check lets T
//! retry, the loop rebases T with `get_rebaseable`, stages it again and commits it again.

use super::*;
use crate::transaction::declarative::test_utils::deleted_rows;
use crate::transaction::{CommitFailure, ConflictedTransaction};

/// The result of a check over one conflicted commit.
#[derive(Debug, PartialEq)]
enum Verdict {
    /// T may retry.
    Retry,
    /// T fails with a conflict at `version`.
    Conflict {
        version: Version,
        kind: ConflictKind,
    },
}

/// The result of a connector loop.
#[derive(Debug, PartialEq)]
enum LoopEnd {
    /// T committed at this version.
    Committed(Version),
    /// The commit wrote nothing, because T failed with this reason.
    Failed(CommitFailure),
    /// A check rejected T. The last verdict of the loop is a `Conflict`.
    Rejected,
}

/// The end of a connector loop, and the verdict of each check that it ran.
#[derive(Debug, PartialEq)]
struct LoopRun {
    end: LoopEnd,
    verdicts: Vec<Verdict>,
}

/// A conflicted commit of T.
type Conflicted = ConflictedTransaction<UpdateTable, Declarative>;

/// A check of one conflicted commit of T.
type Check<'a> = dyn Fn(&Conflicted, &ScopedSyncPlanExecutor) -> Result<Verdict> + 'a;

/// Stages T again on its rebased transaction. The argument is the attempt number, from 1.
type Stage<'a> = dyn FnMut(&mut Transaction<UpdateTable, Declarative>, usize) -> Result<()> + 'a;

/// Commits `first`. On `Conflicted`, runs `check`. If the check lets T retry, rebases T, stages it
/// with `stage` and commits it again.
///
/// The loop stops at the first commit that is not `Conflicted`, or at a check that rejects T. A
/// `Retryable` result ends the loop with `Err`.
fn run_connector_loop(
    engine: &SyncEngine,
    executor: &ScopedSyncPlanExecutor,
    first: Transaction<UpdateTable, Declarative>,
    check: &Check<'_>,
    stage: &mut Stage<'_>,
) -> Result<LoopRun> {
    let mut verdicts = Vec::new();
    let mut txn = first;
    loop {
        let conflicted = match txn.commit_declarative(engine, executor)? {
            CommitResult::Committed(committed) => {
                let end = LoopEnd::Committed(committed.commit_version());
                return Ok(LoopRun { end, verdicts });
            }
            CommitResult::Failed(failure) => {
                return Ok(LoopRun {
                    end: LoopEnd::Failed(failure),
                    verdicts,
                });
            }
            CommitResult::Conflicted(conflicted) => conflicted,
            CommitResult::Retryable(_) => {
                return Err(
                    KernelError::generic("The loop does not handle a retryable commit").into(),
                );
            }
        };
        let verdict = check(&conflicted, executor)?;
        let rejected = matches!(verdict, Verdict::Conflict { .. });
        verdicts.push(verdict);
        if rejected {
            return Ok(LoopRun {
                end: LoopEnd::Rejected,
                verdicts,
            });
        }
        txn = conflicted.get_rebaseable()?;
        stage(&mut txn, verdicts.len())?;
    }
}

/// The base check: `base_occ` over the view. A conflict rejects T. When `base_occ` finds no
/// conflict, T retries.
fn base_check(conflicted: &Conflicted, executor: &ScopedSyncPlanExecutor) -> Result<Verdict> {
    Ok(match base_occ(conflicted, executor)? {
        Some(conflict) => Verdict::Conflict {
            version: conflict.version(),
            kind: conflict.kind(),
        },
        None => Verdict::Retry,
    })
}

/// A check that lets T retry. Kernel's own commit checks decide the outcome.
fn no_check(_: &Conflicted, _: &ScopedSyncPlanExecutor) -> Result<Verdict> {
    Ok(Verdict::Retry)
}

/// A stage closure that stages T's changes again, with the read snapshot of the first attempt.
fn restage_t<'a>(
    engine: &'a SyncEngine,
    executor: &'a ScopedSyncPlanExecutor,
    read_snapshot: &'a SnapshotRef,
) -> impl FnMut(&mut Transaction<UpdateTable, Declarative>, usize) -> Result<()> + 'a {
    move |txn, _attempt| stage_t_changes(txn, engine, executor, read_snapshot)
}

/// A stage closure for a loop that must stop before it stages T again.
fn must_not_restage(_: &mut Transaction<UpdateTable, Declarative>, _: usize) -> Result<()> {
    Err(KernelError::generic("The loop must not stage T again").into())
}

/// The version of the latest snapshot of the table at `url`.
fn latest_version(url: &Url, engine: &SyncEngine) -> Result<Version> {
    Ok(Snapshot::builder_for(url.clone()).build(engine)?.version())
}

/// Base OCC stops the loop at the read-append that the deletion vector update of winner 1 causes.
#[test]
fn base_check_stops_the_loop_at_the_read_append_of_winner_one() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    let first = stage_t(&url, &engine, &executor)?;
    write_winners(
        &url,
        &[
            (3, delete_winner("f", Some(&[2]), &[2, 3, 8])?),
            (4, delete_winner("g", None, &[0])?),
        ],
    );

    let run = run_connector_loop(&engine, &executor, first, &base_check, &mut must_not_restage)?;

    assert_eq!(run.end, LoopEnd::Rejected);
    let kind = ConflictKind::Occ(OccCheck::ReadAppend);
    assert_eq!(run.verdicts, vec![Verdict::Conflict { version: 3, kind }]);
    // T's commit was rejected, so no version after the winners is written.
    assert_eq!(latest_version(&url, &engine)?, 4);
    Ok(())
}

/// A blind-append winner gives no base conflict under WriteSerializable, so the retry commits.
#[test]
fn base_check_lets_the_retry_commit_after_a_blind_append_winner() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    // The base table ends at version 2, so the isolation level is set at version 3.
    write_isolation_level(&url, 3, Some("WriteSerializable"))?;
    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let first = stage_t(&url, &engine, &executor)?;
    let blind_append = json!({"commitInfo": {"operation": "WRITE", "isBlindAppend": true}});
    write_winners(&url, &[(4, vec![blind_append, add_json("h", None, true)])]);

    let run = run_connector_loop(
        &engine,
        &executor,
        first,
        &base_check,
        &mut restage_t(&engine, &executor, &read_snapshot),
    )?;

    assert_eq!(run.end, LoopEnd::Committed(5));
    assert_eq!(run.verdicts, vec![Verdict::Retry]);
    assert_eq!(deleted_rows(&url, &engine, "f")?, vec![2, 5, 7]);
    Ok(())
}

/// T sets the deletion vector of `f` back to {}, and its retry stages the same scan row, read at
/// version 2. The winner's deletion vector update has changed `f` since then, so the retry fails
/// with `CannotRebase`.
#[test]
fn kernel_retry_with_the_old_scan_row_fails_with_cannot_rebase() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let read_files = stage_scan_rows(&executor, &engine, &snapshot)?;
    let restored = stage_new_dv(&executor, "f", &inline_dv(&[])?)?;
    let mut first = declarative_append(&url, &engine)?;
    first.ack_row_tracking_preservation();
    first.update_deletion_vectors_ref(restored.clone(), read_files.clone());
    write_winners(&url, &[(3, delete_winner("f", Some(&[2]), &[2, 3])?)]);

    let mut stage =
        |txn: &mut Transaction<UpdateTable, Declarative>, _attempt: usize| -> Result<()> {
            txn.update_deletion_vectors_ref(restored.clone(), read_files.clone());
            Ok(())
        };
    let run = run_connector_loop(&engine, &executor, first, &no_check, &mut stage)?;

    let failure = CommitFailure::CannotRebase {
        file_id: "f".to_string(),
    };
    assert_eq!(run.end, LoopEnd::Failed(failure));
    assert_eq!(run.verdicts, vec![Verdict::Retry]);
    assert_eq!(deleted_rows(&url, &engine, "f")?, vec![2, 3]);
    assert_eq!(latest_version(&url, &engine)?, 3);
    Ok(())
}

/// A winner removes `f` while T updates its deletion vector. The retry stages the same change,
/// and fails with `FileGone` because `f` has no live add.
#[test]
fn kernel_retry_of_a_dv_update_on_a_removed_file_fails_with_file_gone() -> Result<()> {
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = base_table(&engine, &executor)?;
    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let first = stage_t(&url, &engine, &executor)?;
    let mut winner = declarative_append(&url, &engine)?;
    winner.ack_row_tracking_preservation();
    stage_removes(&mut winner, &executor, &["f"])?;
    winner
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let run = run_connector_loop(
        &engine,
        &executor,
        first,
        &no_check,
        &mut restage_t(&engine, &executor, &read_snapshot),
    )?;

    let failure = CommitFailure::FileGone {
        file_id: "f".to_string(),
    };
    assert_eq!(run.end, LoopEnd::Failed(failure));
    assert_eq!(run.verdicts, vec![Verdict::Retry]);
    assert_eq!(latest_version(&url, &engine)?, 3);
    Ok(())
}
