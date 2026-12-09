//! An engine-run OCC retry loop on a real table, through the conflict APIs of `ConflictView`.
//!
//! Kernel runs no conflict check. The loop below reads the winners from the view, runs its own
//! check, and builds the next attempt with `into_next_attempt`. A landed earlier attempt gives
//! `Committed` from `commit` itself.

use std::sync::Arc;

use delta_kernel::arrow::array::{AsArray as _, Int32Array, RecordBatch};
use delta_kernel::arrow::datatypes::Int32Type;
use delta_kernel::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata, WinningCommits,
};
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::schema::{DataType, StructField};
use delta_kernel::transaction::{CommitResult, Transaction, UpdateTableOperation};
use delta_kernel::{
    Engine, FilteredEngineData, KernelError, KernelResult, KernelResultIterator, Snapshot,
    SnapshotRef, Version,
};
use rstest::rstest;
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use test_utils::{
    create_table_and_load_snapshot, insert_data, insert_data_with, read_scan, test_table_setup,
};
use url::Url;

use crate::common::write_utils::get_simple_int_schema;

type TestEngine = DefaultEngine<TokioBackgroundExecutor>;
type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Writes each commit with a [`FileSystemCommitter`], and then reports an IO error for it.
struct LandThenFailCommitter;

impl Committer for LandThenFailCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        match FileSystemCommitter::new().commit(engine, actions, commit_metadata)? {
            CommitResponse::Committed { .. } => Err(KernelError::IOError(std::io::Error::other(
                "simulated error after the write",
            ))),
            response => Ok(response),
        }
    }

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> delta_kernel::Result<WinningCommits> {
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

/// The engine's commit loop for a blind append of `rows`. It returns the version of the commit.
///
/// A retryable error retries the same transaction. A conflict starts the next attempt after the
/// winning commits. The loop makes at most three commit calls.
async fn commit_append_with_retries(
    engine: &Arc<TestEngine>,
    mut txn: Transaction,
    rows: &[i32],
) -> TestResult<Version> {
    stage_rows(engine, &mut txn, rows).await?;
    for _ in 0..3 {
        let view = match txn.commit(engine.as_ref())? {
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
        // The connector's check: a blind append adds only files, so it retries after any winner.
        let (snapshot, committer) = view.into_next_attempt(engine.as_ref())?;
        txn = blind_append(engine, &snapshot, committer)?;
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
    txn.add_files(add_files);
    Ok(())
}

fn blind_append(
    engine: &TestEngine,
    snapshot: &SnapshotRef,
    committer: Box<dyn Committer>,
) -> TestResult<Transaction> {
    Ok(snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_blind_append()
        .build(engine, committer)?)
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
#[case::winning_append(Box::new(FileSystemCommitter::new()), Some(10), 2, vec![1, 2, 10])]
#[case::landed_attempt(Box::new(LandThenFailCommitter), None, 1, vec![1, 2])]
#[case::landed_rebased_attempt(Box::new(LandThenFailCommitter), Some(10), 2, vec![1, 2, 10])]
#[tokio::test]
async fn engine_loop_commits_an_append_once(
    #[case] committer: Box<dyn Committer>,
    #[case] winner: Option<i32>,
    #[case] expected_version: Version,
    #[case] expected_rows: Vec<i32>,
) -> TestResult {
    // GIVEN: A blind append on a table, and an optional winner that commits before the append.
    let (_tempdir, table_path, engine) = test_table_setup()?;
    let snapshot =
        create_table_and_load_snapshot(&table_path, get_simple_int_schema(), engine.as_ref(), &[])?;
    let url = snapshot.table_root().clone();
    let txn = blind_append(&engine, &snapshot, committer)?;
    if let Some(value) = winner {
        let rows = vec![Arc::new(Int32Array::from(vec![value])) as _];
        insert_data(snapshot, &engine, rows)
            .await?
            .unwrap_committed();
    }

    // WHEN: The engine loop commits the append.
    let version = commit_append_with_retries(&engine, txn, &[1, 2]).await?;

    // THEN: The append commits at the expected version, and the table holds its rows once.
    assert_eq!(version, expected_version);
    assert_eq!(sorted_rows(&engine, &url)?, expected_rows);
    Ok(())
}

#[rstest]
#[tokio::test]
async fn next_attempt_keeps_a_schema_change_after_a_winning_blind_append(
    #[values(&[][..], &[("delta.columnMapping.mode", "name")][..])] properties: &[(&str, &str)],
) -> TestResult {
    let (_tempdir, table_path, engine) = test_table_setup()?;
    let schema = get_simple_int_schema();
    let snapshot =
        create_table_and_load_snapshot(&table_path, schema, engine.as_ref(), properties)?;
    let url = snapshot.table_root().clone();
    let txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
        .add_column(StructField::nullable("extra", DataType::STRING))
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
    let rows = vec![Arc::new(Int32Array::from(vec![10])) as _];
    let committer = Box::new(FileSystemCommitter::new());
    let winner = insert_data_with(snapshot, &engine, rows, committer, "WRITE", true, true).await?;
    winner.unwrap_committed();
    let CommitResult::Conflicted(conflicted) = txn.commit(engine.as_ref())? else {
        panic!("expected a conflict");
    };

    // The connector builds the alter-table attempt again on the snapshot after the winner.
    let (snapshot, committer) = conflicted.into_next_attempt(engine.as_ref())?;
    let next = snapshot
        .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
        .add_column(StructField::nullable("extra", DataType::STRING))
        .build(engine.as_ref(), committer)?;
    let committed = next.commit(engine.as_ref())?.unwrap_committed();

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
