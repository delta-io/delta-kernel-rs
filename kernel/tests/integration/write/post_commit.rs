//! Integration tests for post-commit snapshot propagation and write-parquet partition-context
//! error paths.

use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::arrow::array::{Int32Array, RecordBatch};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::expressions::Scalar;
use delta_kernel::schema::schema_ref;
use delta_kernel::transaction::create_table::create_table as create_table_txn;
use delta_kernel::{KernelError, Snapshot};
use rstest::rstest;
use tempfile::tempdir;
use test_utils::rstest_reuse::apply;
use test_utils::{
    TransactionTestHelper, begin_transaction_with, create_default_engine, setup_test_tables,
    test_all_txn_modes, write_batch_to_table,
};
use url::Url;

use crate::common::write_utils::get_simple_int_schema;

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_post_commit_snapshot_create_then_insert(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = tempdir().unwrap();
    let table_url = Url::from_directory_path(temp_dir.path()).unwrap();
    let engine = create_default_engine(&table_url)?;
    let schema = get_simple_int_schema();

    // WHEN: Create the table and inspect the commit result.
    let txn = helper.build_txn(
        create_table_txn(table_url.as_str(), schema, env!("CARGO_PKG_VERSION"), true),
        engine.as_ref(),
    )?;
    let committed = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    // THEN: Version zero starts both maintenance counters at one.
    assert_eq!(committed.commit_version(), 0);
    assert_eq!(committed.post_commit_stats().commits_since_checkpoint, 1);
    assert_eq!(
        committed.post_commit_stats().commits_since_log_compaction,
        1
    );
    let mut current_snapshot = committed
        .post_commit_snapshot()
        .expect("commit must return its snapshot")
        .clone();
    assert_eq!(current_snapshot.version(), 0);

    // WHEN: Chain writes from each committed version.
    for _ in 1..=10 {
        let txn = begin_transaction_with(
            &helper,
            current_snapshot.clone(),
            engine.as_ref(),
            delta_kernel::transaction::UpdateTableOperation::Write,
            "test",
            true,
            |builder| builder,
        )?;

        let committed = helper
            .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
            .unwrap_committed();
        let next_snapshot = committed
            .post_commit_snapshot()
            .expect("commit must return its snapshot")
            .clone();

        // THEN: The new version retains the table schema and location.
        assert_eq!(next_snapshot.version(), current_snapshot.version() + 1);
        assert_eq!(next_snapshot.version(), committed.commit_version());
        assert_eq!(next_snapshot.schema(), current_snapshot.schema());
        assert_eq!(next_snapshot.table_root(), current_snapshot.table_root());
        current_snapshot = next_snapshot;
    }

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_write_parquet_succeed_with_logical_partition_names(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "letter": STRING,
    };

    for (table_url, engine, _store, _table_name) in setup_test_tables(
        schema.clone(),
        &["letter"],
        None,
        "test_partition_translate",
    )
    .await?
    {
        let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;

        // Create data with only the non-partition column
        let data_schema = schema_ref! { nullable "id": INTEGER };
        let batch = RecordBatch::try_new(
            Arc::new(
                data_schema
                    .as_ref()
                    .try_into_arrow()
                    .map_err(KernelError::from)?,
            ),
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
        )
        .map_err(KernelError::from)?;

        // Pass partition values with logical name -- should succeed
        let result = write_batch_to_table(
            &helper,
            &snapshot,
            &engine,
            batch,
            HashMap::from([("letter".to_string(), Scalar::String("a".into()))]),
        )
        .await;
        assert!(
            result.is_ok(),
            "write_parquet should succeed with valid logical partition name"
        );
    }
    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_write_context_builder_rejects_partition_values_on_unpartitioned_table(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let schema = get_simple_int_schema();

    for (table_url, engine, _store, _table_name) in
        setup_test_tables(schema.clone(), &[], None, "test_partition_reject").await?
    {
        let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
        let txn = begin_transaction_with(
            &helper,
            snapshot.clone(),
            &engine,
            delta_kernel::transaction::UpdateTableOperation::Write,
            "test",
            true,
            |builder| builder,
        )?;
        let write_state = txn.write_state()?;

        let result = write_state
            .write_context_builder()
            .with_partition_values(HashMap::from([(
                "nonexistent".to_string(),
                Scalar::String("val".into()),
            )]))
            .build();
        let err = result.expect_err("partition values should fail on an unpartitioned table");
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("table is not partitioned"),
            "Error should indicate table is not partitioned, got: {err_msg}"
        );
    }
    Ok(())
}
