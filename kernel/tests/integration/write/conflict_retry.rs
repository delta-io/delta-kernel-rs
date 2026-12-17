//! An engine-run optimistic concurrency control (OCC) retry loop on a real table, through the
//! conflict APIs of `ConflictView`.
//!
//! Kernel runs no conflict check. The loop builds the next attempt from the snapshot at the last
//! winner, `into_snapshot`, and retries after every conflict. A retried commit call that conflicts
//! gives `CommitOutcomeUnknown` from `commit`.

use std::sync::Arc;

use delta_kernel::arrow::array::{AsArray as _, Int32Array, RecordBatch};
use delta_kernel::arrow::datatypes::Int32Type;
use delta_kernel::committer::{Committer, FileSystemCommitter};
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::schema::{DataType, StructField};
use delta_kernel::transaction::{CommitResult, Transaction, UpdateTableOperation};
use delta_kernel::{KernelError, Snapshot, SnapshotRef, Version};
use rstest::rstest;
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use test_utils::{
    create_table_and_load_snapshot, insert_data, insert_data_with, read_scan, test_table_setup,
};
use url::Url;

use crate::common::write_utils::{
    FailFirstThenConflict, LandedThenConflict, get_simple_int_schema,
};

type TestEngine = DefaultEngine<TokioBackgroundExecutor>;
type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const APP_ID: &str = "test-engine-loop";
const TXN_VERSION: i64 = 1;

/// The engine's commit loop for a blind append of `rows`. It returns the version of the commit.
///
/// A retryable error retries the same transaction. A conflict starts the next attempt after the
/// winning commits. The loop makes at most three commit calls.
async fn commit_append_with_retries(
    engine: &Arc<TestEngine>,
    mut txn: Transaction,
    rows: &[i32],
    committer: &dyn Committer,
) -> TestResult<Version> {
    stage_rows(engine, &mut txn, rows).await?;
    for _ in 0..3 {
        let view = match txn.commit(engine.as_ref(), committer)? {
            CommitResult::Committed(committed) => {
                return Ok(committed.commit_version());
            }
            CommitResult::Retryable(retryable) => {
                txn = retryable.transaction;
                continue;
            }
            CommitResult::Conflicted(view) => view,
            _ => return Err("unknown commit result".into()),
        };
        // The first winner can be this append's own write, when a resent request landed. The app
        // ID check tells that case apart before the rebase.
        let first_winner = view.winners().start_version();
        let snapshot = view.into_snapshot(engine.as_ref())?;
        if snapshot
            .reader()
            .get_app_id_version(APP_ID, engine.as_ref())?
            == Some(TXN_VERSION)
        {
            return Ok(first_winner);
        }
        // The loop rebases the blind append without checking the winners. The append reads no
        // table data, so a winning commit cannot change the rows it writes.
        txn = blind_append(engine, &snapshot)?;
        stage_rows(engine, &mut txn, rows).await?;
    }
    Err("the append did not commit in 3 attempts".into())
}

async fn stage_rows(engine: &TestEngine, txn: &mut Transaction, rows: &[i32]) -> TestResult {
    let schema = Arc::new(get_simple_int_schema().as_ref().try_into_arrow()?);
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(rows.to_vec()))])?;
    let write_context = txn.write_state()?.write_context_builder().build()?;
    let add_files = engine
        .write_parquet(&ArrowEngineData::new(batch), &write_context)
        .await?;
    txn.stage_file_additions(add_files);
    Ok(())
}

fn blind_append(engine: &TestEngine, snapshot: &SnapshotRef) -> TestResult<Transaction> {
    Ok(snapshot
        .clone()
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .with_blind_append()
        .with_transaction_id(APP_ID, TXN_VERSION)
        .build(engine)?)
}

fn sorted_rows(engine: &Arc<TestEngine>, url: &Url) -> TestResult<Vec<i32>> {
    let snapshot = Snapshot::builder_for(url.clone()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let mut rows: Vec<i32> = read_scan(&scan, engine.clone())?
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .to_vec()
        })
        .collect();
    rows.sort();
    Ok(rows)
}

#[rstest]
#[case::no_winner(None, 1, vec![1, 2])]
#[case::winning_append(Some(10), 2, vec![1, 2, 10])]
#[tokio::test]
async fn engine_loop_commits_an_append_once(
    #[case] winner: Option<i32>,
    #[case] expected_version: Version,
    #[case] expected_rows: Vec<i32>,
) -> TestResult {
    // GIVEN: A blind append on a table, and an optional winner that commits before the append.
    let (_tempdir, table_path, engine) = test_table_setup()?;
    let snapshot = create_table_and_load_snapshot(
        &table_path,
        get_simple_int_schema(),
        engine.as_ref(),
        &[], /* properties */
    )?;
    let url = snapshot.table_root().clone();
    let txn = blind_append(&engine, &snapshot)?;
    if let Some(value) = winner {
        let rows = vec![Arc::new(Int32Array::from(vec![value])) as _];
        insert_data(snapshot, &engine, rows)
            .await?
            .unwrap_committed();
    }

    // WHEN: The engine loop commits the append.
    let version =
        commit_append_with_retries(&engine, txn, &[1, 2], &FileSystemCommitter::new()).await?;

    // THEN: The append commits at the expected version, and the table holds its rows once.
    assert_eq!(version, expected_version);
    assert_eq!(sorted_rows(&engine, &url)?, expected_rows);
    Ok(())
}

#[tokio::test]
async fn landed_commit_reported_as_conflict_is_returned_without_a_second_commit() -> TestResult {
    // GIVEN: A blind append whose commit lands at version 1, and whose commit call reports a
    // conflict at version 1.
    let (_tempdir, table_path, engine) = test_table_setup()?;
    let snapshot = create_table_and_load_snapshot(
        &table_path,
        get_simple_int_schema(),
        engine.as_ref(),
        &[], /* properties */
    )?;
    let url = snapshot.table_root().clone();
    let txn = blind_append(&engine, &snapshot)?;

    // WHEN: The engine loop commits the append.
    let version = commit_append_with_retries(&engine, txn, &[1, 2], &LandedThenConflict).await?;

    // THEN: The loop returns the landed version, and the table holds the rows once.
    assert_eq!(version, 1);
    assert_eq!(sorted_rows(&engine, &url)?, vec![1, 2]);
    Ok(())
}

#[tokio::test]
async fn retried_commit_call_that_conflicts_gives_outcome_unknown() -> TestResult {
    // GIVEN: A blind append whose first commit call fails with an IO error, and whose retried
    // commit call conflicts.
    let (_tempdir, table_path, engine) = test_table_setup()?;
    let snapshot = create_table_and_load_snapshot(
        &table_path,
        get_simple_int_schema(),
        engine.as_ref(),
        &[], /* properties */
    )?;
    let txn = blind_append(&engine, &snapshot)?;

    // WHEN: The engine loop commits the append.
    let error =
        commit_append_with_retries(&engine, txn, &[1, 2], &FailFirstThenConflict::default())
            .await
            .unwrap_err();

    // THEN: The loop fails with CommitOutcomeUnknown and does not rebase.
    let is_outcome_unknown = matches!(
        error.downcast_ref::<delta_kernel::Error>(),
        Some(delta_kernel::Error::Kernel(source))
            if matches!(source.without_backtrace(), KernelError::CommitOutcomeUnknown { .. })
    );
    assert!(is_outcome_unknown, "unexpected error: {error}");
    Ok(())
}

#[rstest]
#[tokio::test]
async fn alter_table_retried_after_a_winning_blind_append_adds_the_column(
    #[values(&[][..], &[("delta.columnMapping.mode", "name")][..])] properties: &[(&str, &str)],
) -> TestResult {
    // GIVEN: An alter-table transaction on version 0, and a blind append that wins version 1.
    let (_tempdir, table_path, engine) = test_table_setup()?;
    let schema = get_simple_int_schema();
    let snapshot =
        create_table_and_load_snapshot(&table_path, schema, engine.as_ref(), properties)?;
    let url = snapshot.table_root().clone();
    let txn = snapshot
        .clone()
        .update_table(
            UpdateTableOperation::AlterTable,
            "test-engine",
            false, /* data_change */
        )
        .add_column(StructField::nullable("extra", DataType::STRING))
        .build(engine.as_ref())?;
    let rows = vec![Arc::new(Int32Array::from(vec![10])) as _];
    let committer = Box::new(FileSystemCommitter::new());
    let winner = insert_data_with(
        snapshot, &engine, rows, committer, "WRITE", /* data_change */ true,
        /* is_blind_append */ true,
    )
    .await?;
    winner.unwrap_committed();

    // WHEN: The alter-table transaction commits and conflicts with the winner.
    let conflicted = txn
        .commit(engine.as_ref(), &FileSystemCommitter::new())?
        .unwrap_conflicted();
    // THEN: The commit returns a conflict view.

    // WHEN: The connector builds the alter-table attempt again on the snapshot after the winner,
    // and commits it.
    let snapshot = conflicted.into_snapshot(engine.as_ref())?;
    let next = snapshot
        .update_table(
            UpdateTableOperation::AlterTable,
            "test-engine",
            false, /* data_change */
        )
        .add_column(StructField::nullable("extra", DataType::STRING))
        .build(engine.as_ref())?;
    let committed = next
        .commit(engine.as_ref(), &FileSystemCommitter::new())?
        .unwrap_committed();

    // THEN: The retried attempt commits at version 2 and keeps the added column.
    assert_eq!(committed.commit_version(), 2);
    let snapshot = Snapshot::builder_for(url).build(engine.as_ref())?;
    assert!(snapshot.schema().field("extra").is_some());
    assert_eq!(
        committed.post_commit_snapshot().unwrap().schema(),
        snapshot.schema()
    );
    let batches = read_scan(&snapshot.scan_builder().build()?, engine.clone())?;
    let [batch] = batches.as_slice() else {
        panic!("expected one batch, got {}", batches.len());
    };
    assert_eq!(batch.column(0).as_primitive::<Int32Type>().values(), &[10]);
    assert_eq!(batch.column(1).null_count(), 1);
    Ok(())
}
