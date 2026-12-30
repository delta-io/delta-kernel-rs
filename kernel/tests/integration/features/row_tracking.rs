use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::actions::deletion_vector_writer::KernelDeletionVector;
use delta_kernel::arrow::array::{Array, AsArray, Int32Array, Int64Array, StringArray};
use delta_kernel::arrow::datatypes::{
    DataType as ArrowDataType, Field, Int32Type, Int64Type, Schema as ArrowSchema,
};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{DynObjectStore, ObjectStoreExt};
use delta_kernel::schema::{MetadataColumnSpec, SchemaRef, StructField, schema_ref};
use delta_kernel::transaction::CommitResult;
use delta_kernel::{KernelError, KernelResult, Snapshot, Version};
use itertools::Itertools;
use rstest::rstest;
use serde_json::{Deserializer, Value};
use tempfile::{TempDir, tempdir};
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use test_utils::log_compaction::write_compaction_from_commits;
use test_utils::rstest_reuse::apply;
use test_utils::table_builder::{FeatureSet, LogState, TestTableBuilder};
use test_utils::{
    TransactionTestHelper, add_commit, assert_result_error_with_message, begin_transaction_with,
    collect_row_ids, create_default_engine_mt_executor, create_table,
    create_table_and_load_snapshot, engine_store_setup, get_materialized_row_tracking_column_names,
    load_and_begin_transaction, load_and_begin_transaction_with, read_actions_from_commit,
    read_add_infos, read_scan, record_batch_to_bytes, test_all_txn_modes, test_read,
    test_table_setup,
};
use url::Url;

use crate::common::read_utils::read_row_tracking_scan;
#[cfg(feature = "declarative-plans")]
use crate::common::write_utils::write_log_compaction;
use crate::common::write_utils::{
    create_dv_update_transaction, get_scan_files, set_table_properties,
    write_deletion_vector_to_store,
};

/// Helper function to create a simple table with row tracking enabled.
async fn create_row_tracking_table(
    tmp_dir: &TempDir,
    table_name: &str,
    schema: SchemaRef,
) -> KernelResult<(
    Url,
    Arc<DefaultEngine<TokioBackgroundExecutor>>,
    Arc<DynObjectStore>,
)> {
    create_row_tracking_table_with_features(tmp_dir, table_name, schema, &[], &[]).await
}

/// Helper function to create a row-tracking table with additional features
async fn create_row_tracking_table_with_features(
    tmp_dir: &TempDir,
    table_name: &str,
    schema: SchemaRef,
    extra_reader_writer_features: &[&str],
    extra_writer_features: &[&str],
) -> KernelResult<(
    Url,
    Arc<DefaultEngine<TokioBackgroundExecutor>>,
    Arc<DynObjectStore>,
)> {
    let tmp_test_dir_url = Url::from_directory_path(tmp_dir.path())
        .map_err(|_| KernelError::generic("Failed to convert directory path to URL"))?;
    let (store, engine, table_location) = engine_store_setup(table_name, Some(&tmp_test_dir_url));

    let reader_features = extra_reader_writer_features.to_vec();
    let mut writer_features = vec!["domainMetadata", "rowTracking"];
    writer_features.extend_from_slice(extra_reader_writer_features);
    writer_features.extend_from_slice(extra_writer_features);

    let table_url = create_table(
        store.clone(),
        table_location,
        schema,
        &[],  // no partition columns
        true, // use 37 protocol
        reader_features,
        writer_features,
    )
    .await
    .map_err(|e| KernelError::generic(format!("Failed to create table: {e}")))?;

    Ok((table_url, Arc::new(engine), store))
}

/// Helper function to write data and return the number of records written.
async fn write_data_to_table<M: TransactionTestHelper>(
    helper: &M,
    table_url: &Url,
    engine: Arc<DefaultEngine<TokioBackgroundExecutor>>,
    data: Vec<ArrowEngineData>,
) -> delta_kernel::Result<CommitResult<delta_kernel::transaction::UpdateTable, M>> {
    let state = helper.new_state(None);
    let mut txn = load_and_begin_transaction_with(
        helper,
        table_url.clone(),
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?;

    // Write data out by spawning async tasks to simulate executors
    let write_context = Arc::new(txn.write_state()?.write_context_builder().build()?);
    let tasks = data.into_iter().map(|data| {
        let engine = engine.clone();
        let write_context = write_context.clone();
        tokio::task::spawn(async move { engine.write_parquet(&data, write_context.as_ref()).await })
    });

    let add_files_metadata = futures::future::join_all(tasks).await.into_iter().flatten();

    for meta in add_files_metadata {
        let metadata = meta?;
        helper.stage_file_additions(&mut txn, metadata, &state)?;
    }

    // Commit the transaction
    helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)
}

/// Helper function to create a row-tracking table with a single `number: INTEGER` column.
async fn setup_number_table(
    tmp_dir: &TempDir,
    name: &str,
) -> KernelResult<(
    SchemaRef,
    Url,
    Arc<DefaultEngine<TokioBackgroundExecutor>>,
    Arc<DynObjectStore>,
)> {
    setup_number_table_with_features(tmp_dir, name, &[], &[]).await
}

/// Helper function to create a row-tracking table with a single `number: INTEGER` column and
/// additional features enabled.
pub(crate) async fn setup_number_table_with_features(
    tmp_dir: &TempDir,
    name: &str,
    extra_reader_writer_features: &[&str],
    extra_writer_features: &[&str],
) -> KernelResult<(
    SchemaRef,
    Url,
    Arc<DefaultEngine<TokioBackgroundExecutor>>,
    Arc<DynObjectStore>,
)> {
    let schema = schema_ref! { nullable "number": INTEGER };
    let (table_url, engine, store) = create_row_tracking_table_with_features(
        tmp_dir,
        name,
        schema.clone(),
        extra_reader_writer_features,
        extra_writer_features,
    )
    .await?;
    Ok((schema, table_url, engine, store))
}

/// Helper function to create an Arc<dyn Array> from an i32 vector.
fn int32_array(data: Vec<i32>) -> Arc<dyn Array> {
    Arc::new(Int32Array::from(data))
}

/// Helper function to create an Arc<dyn Array> from an i64 vector.
fn int64_array(data: Vec<i64>) -> Arc<dyn Array> {
    Arc::new(Int64Array::from(data))
}

/// Helper function to create an Arc<dyn Array> from a String vector.
fn string_array(data: Vec<String>) -> Arc<dyn Array> {
    Arc::new(StringArray::from(data))
}

/// Helper function to generate ArrowEngineData from batches of Arrow arrays.
fn generate_data<I>(schema: SchemaRef, batches: I) -> KernelResult<Vec<ArrowEngineData>>
where
    I: IntoIterator<Item = Vec<Arc<dyn Array>>>,
{
    let arrow_schema: Arc<ArrowSchema> = Arc::new(schema.as_ref().try_into_arrow()?);
    batches
        .into_iter()
        .map(|batch_columns| -> KernelResult<ArrowEngineData> {
            let record_batch = RecordBatch::try_new(arrow_schema.clone(), batch_columns)?;
            Ok(ArrowEngineData::new(record_batch))
        })
        .collect::<KernelResult<Vec<_>>>()
}

/// Helper function to verify row tracking-related information in a commit.
async fn verify_row_tracking_in_commit(
    store: &Arc<DynObjectStore>,
    table_url: &Url,
    commit_version: u64,
    expected_base_row_ids: Vec<i64>,
    expected_row_id_high_water_mark: i64,
) -> KernelResult<()> {
    let commit_url = table_url.join(&format!("_delta_log/{commit_version:020}.json"))?;
    let commit = store.get(&Path::from_url_path(commit_url.path())?).await?;

    let parsed_actions: Vec<_> = Deserializer::from_slice(&commit.bytes().await?)
        .into_iter::<Value>()
        .try_collect()?;

    // Extract base row IDs and default commit versions
    let (mut base_row_ids, default_commit_versions): (Vec<_>, Vec<_>) = parsed_actions
        .iter()
        .filter_map(|action| {
            action.get("add").map(|add| {
                let base_row_id = add
                    .get("baseRowId")
                    .cloned()
                    .expect("Add action should have baseRowId field")
                    .as_i64()
                    .expect("baseRowId should be an i64");
                let default_commit_version = add
                    .get("defaultRowCommitVersion")
                    .cloned()
                    .expect("Add action should have defaultRowCommitVersion field")
                    .as_i64()
                    .expect("defaultRowCommitVersion should be an i64");
                (base_row_id, default_commit_version)
            })
        })
        .unzip();
    base_row_ids.sort();

    assert_eq!(base_row_ids, expected_base_row_ids);
    assert_eq!(
        default_commit_versions,
        vec![commit_version as i64; default_commit_versions.len()]
    );

    // Extract the row ID high water mark
    let row_tracking_domain_config = parsed_actions
        .iter()
        .filter_map(|action| {
            action.get("domainMetadata").and_then(|meta| {
                let domain = meta
                    .get("domain")
                    .expect("Domain metadata must have a domain");
                match domain.as_str() {
                    Some("delta.rowTracking") => Some(
                        meta.get("configuration")
                            .expect("Domain metadata must have a configuration")
                            .as_str()
                            .expect("Configuration should be a string"),
                    ),
                    _ => None,
                }
            })
        })
        .collect::<Vec<_>>();

    assert_eq!(
        row_tracking_domain_config.len(),
        1,
        "There must be exactly one row tracking domain metadata action"
    );

    let row_id_high_water_mark = serde_json::from_str::<Value>(row_tracking_domain_config[0])?
        .get("rowIdHighWaterMark")
        .expect("rowIdHighWaterMark should be present")
        .as_i64()
        .expect("rowIdHighWaterMark should be an i64");
    assert_eq!(
        row_id_high_water_mark, expected_row_id_high_water_mark,
        "rowIdHighWaterMark should match expected value"
    );

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_append_rejects_row_id_overflow(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // GIVEN: a table whose high-water mark already uses the last row ID.
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) =
        setup_number_table(&tmp_test_dir, "test_row_id_overflow").await?;
    let high_water_mark = format!(
        r#"{{"domainMetadata":{{"domain":"delta.rowTracking","configuration":"{{\"rowIdHighWaterMark\":{}}}","removed":false}}}}"#,
        i64::MAX
    );
    add_commit(table_url.as_str(), store.as_ref(), 1, high_water_mark).await?;

    // WHEN: one more row is appended.
    let data = generate_data(schema, [vec![int32_array(vec![1])]])?;
    let result = write_data_to_table(&helper, &table_url, engine.clone(), data).await;

    // THEN: the commit fails and publishes nothing.
    assert_result_error_with_message(result, "would overflow LONG");
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(snapshot.version(), 1);
    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_append(helper: impl TransactionTestHelper) -> delta_kernel::Result<()> {
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) =
        setup_number_table(&tmp_test_dir, "test_append").await?;

    // Create two new arrow record batches to append
    let data = generate_data(
        schema.clone(),
        [
            vec![int32_array(vec![1, 2, 3])],
            vec![int32_array(vec![4, 5, 6])],
        ],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    // Verify the commit was written correctly
    verify_row_tracking_in_commit(
        &store,
        &table_url,
        1,          // commit to verify
        vec![0, 3], // expected base row IDs
        5,          // expected high watermark
    )
    .await?;

    // Verify the data can still be read correctly
    test_read(
        &ArrowEngineData::new(
            RecordBatch::try_new(
                Arc::new(
                    schema
                        .as_ref()
                        .try_into_arrow()
                        .map_err(KernelError::from)?,
                ),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6]))],
            )
            .map_err(KernelError::from)?,
        ),
        &table_url,
        engine,
    )?;

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_single_record_batches(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) =
        setup_number_table(&tmp_test_dir, "test_single_records").await?;

    // Write individual records in separate batches
    let data = generate_data(
        schema.clone(),
        [
            vec![int32_array(vec![1])],
            vec![int32_array(vec![2])],
            vec![int32_array(vec![3])],
        ],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    // Verify the commit was written correctly
    verify_row_tracking_in_commit(
        &store,
        &table_url,
        1,             // commit to verify
        vec![0, 1, 2], // expected base row IDs
        2,             // expected high watermark
    )
    .await?;

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_large_batch(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) =
        setup_number_table(&tmp_test_dir, "test_large_batch").await?;

    // Write a large batch with 1000 records
    let large_batch: Vec<i32> = (1..=1000).collect();
    let data = generate_data(schema.clone(), [vec![int32_array(large_batch.clone())]])?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    // Verify the commit was written correctly
    verify_row_tracking_in_commit(
        &store,
        &table_url,
        1,       // commit to verify
        vec![0], // expected base row IDs
        999,     // expected high watermark
    )
    .await?;

    // Verify the data can still be read correctly
    test_read(
        &ArrowEngineData::new(
            RecordBatch::try_new(
                Arc::new(
                    schema
                        .as_ref()
                        .try_into_arrow()
                        .map_err(KernelError::from)?,
                ),
                vec![Arc::new(Int32Array::from(large_batch))],
            )
            .map_err(KernelError::from)?,
        ),
        &table_url,
        engine,
    )?;

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_consecutive_transactions(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) =
        setup_number_table(&tmp_test_dir, "test_consecutive_commits").await?;

    // First transaction: write two batches with 3 records each
    let data_1 = generate_data(
        schema.clone(),
        [
            vec![int32_array(vec![1, 2, 3])],
            vec![int32_array(vec![4, 5, 6])],
        ],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data_1)
            .await?
            .is_committed()
    );

    // Verify first commit
    verify_row_tracking_in_commit(
        &store,
        &table_url,
        1,          // commit to verify
        vec![0, 3], // expected base row IDs
        5,          // expected high watermark
    )
    .await?;

    // Second transaction: write one batch with 2 records
    // This should read the existing row tracking domain metadata and assign base row IDs starting
    // from 6
    let data_2 = generate_data(schema.clone(), [vec![int32_array(vec![7, 8])]])?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data_2)
            .await?
            .is_committed()
    );

    // Verify second commit
    verify_row_tracking_in_commit(
        &store,
        &table_url,
        2,       // commit to verify
        vec![6], // expected base row IDs
        7,       // expected high watermark
    )
    .await?;

    // Verify the data can still be read correctly
    test_read(
        &ArrowEngineData::new(
            RecordBatch::try_new(
                Arc::new(
                    schema
                        .as_ref()
                        .try_into_arrow()
                        .map_err(KernelError::from)?,
                ),
                vec![Arc::new(Int32Array::from(vec![7, 8, 1, 2, 3, 4, 5, 6]))],
            )
            .map_err(KernelError::from)?,
        ),
        &table_url,
        engine,
    )?;

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_three_consecutive_transactions(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let schema = schema_ref! {
        nullable "id": LONG,
        nullable "name": STRING,
    };

    let (table_url, engine, store) =
        create_row_tracking_table(&tmp_test_dir, "test_three_transactions", schema.clone()).await?;

    // First transaction
    let data_1 = generate_data(
        schema.clone(),
        [
            vec![int64_array(vec![1]), string_array(vec!["a".to_string()])],
            vec![
                int64_array(vec![2, 3, 4]),
                string_array(vec!["b".to_string(), "c".to_string(), "d".to_string()]),
            ],
            vec![
                int64_array(vec![5, 6]),
                string_array(vec!["e".to_string(), "f".to_string()]),
            ],
        ],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data_1)
            .await?
            .is_committed()
    );

    verify_row_tracking_in_commit(
        &store,
        &table_url,
        1,             // commit to verify
        vec![0, 1, 4], // expected base row IDs
        5,             // expected high watermark
    )
    .await?;

    // Second transaction
    let data_2 = generate_data(
        schema.clone(),
        [vec![
            int64_array(vec![7, 8]),
            string_array(vec!["g".to_string(), "h".to_string()]),
        ]],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data_2)
            .await?
            .is_committed()
    );

    verify_row_tracking_in_commit(
        &store,
        &table_url,
        2,       // commit to verify
        vec![6], // expected base row IDs
        7,       // expected high watermark
    )
    .await?;

    // Third transaction
    let data_3 = generate_data(
        schema.clone(),
        [
            vec![
                int64_array(vec![9, 10]),
                string_array(vec!["i".to_string(), "j".to_string()]),
            ],
            vec![
                int64_array(vec![11, 12]),
                string_array(vec!["k".to_string(), "l".to_string()]),
            ],
        ],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data_3)
            .await?
            .is_committed()
    );

    verify_row_tracking_in_commit(
        &store,
        &table_url,
        3,           // commit to verify
        vec![8, 10], // expected base row IDs
        11,          // expected high watermark
    )
    .await?;

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_with_regular_and_empty_adds(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) =
        setup_number_table(&tmp_test_dir, "test_append").await?;

    // Create two regular and one empty arrow record batches to append
    let data = generate_data(
        schema.clone(),
        [
            vec![int32_array(vec![1, 2, 3])],
            vec![int32_array(Vec::<i32>::new())],
            vec![int32_array(vec![4, 5, 6])],
        ],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    // Verify the commit was written correctly
    verify_row_tracking_in_commit(
        &store,
        &table_url,
        1,             // commit to verify
        vec![0, 3, 3], // expected base row IDs
        5,             // expected high watermark
    )
    .await?;

    // Verify the data can still be read correctly
    test_read(
        &ArrowEngineData::new(
            RecordBatch::try_new(
                Arc::new(
                    schema
                        .as_ref()
                        .try_into_arrow()
                        .map_err(KernelError::from)?,
                ),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6]))],
            )
            .map_err(KernelError::from)?,
        ),
        &table_url,
        engine,
    )?;

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_with_empty_adds(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) =
        setup_number_table(&tmp_test_dir, "test_append").await?;

    // Create two new _empty_ arrow record batches to append
    let data = generate_data(
        schema.clone(),
        [
            vec![int32_array(Vec::<i32>::new())],
            vec![int32_array(Vec::<i32>::new())],
        ],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    // Verify the commit was written correctly
    // NB: The expected high water mark is a bit unintuitive here, as we are appending empty
    // batches. Appending empty batches means that we assign the same base row ID multiple times
    // and that the high water mark is lower than the last assigned base row ID (because that
    // base row ID has no actual row attached to it).
    verify_row_tracking_in_commit(
        &store,
        &table_url,
        1,          // commit to verify
        vec![0, 0], // expected base row IDs
        -1,         // expected high watermark
    )
    .await?;

    // Verify that the table is empty
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let batches = read_scan(&scan, engine)?;

    assert!(batches.is_empty(), "Table should be empty");

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_without_adds(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let (_schema, table_url, engine, store) =
        setup_number_table(&tmp_test_dir, "test_consecutive_commits").await?;
    let txn = load_and_begin_transaction(&helper, table_url.clone(), engine.as_ref())?;

    // Commit without adding any add files
    assert!(
        helper
            .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
            .is_committed()
    );

    // Fetch and parse the commit
    let commit_url = table_url
        .join(&format!("_delta_log/{:020}.json", 1))
        .map_err(KernelError::from)?;
    let commit = store
        .get(&Path::from_url_path(commit_url.path()).map_err(KernelError::from)?)
        .await
        .map_err(KernelError::from)?;

    let parsed_actions: Vec<_> =
        Deserializer::from_slice(&commit.bytes().await.map_err(KernelError::from)?)
            .into_iter::<Value>()
            .try_collect()
            .map_err(KernelError::from)?;

    // Verify that there only is a commit info action
    // NOTE: We specifically test that we don't write domain metadata for commits without actual
    // data
    assert_eq!(parsed_actions.len(), 1, "Expected only one action");
    assert!(parsed_actions[0].get("commitInfo").is_some());

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_row_tracking_parallel_transactions_conflict(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) =
        setup_number_table(&tmp_test_dir, "test_parallel_row_tracking").await?;

    let engine1 = engine.clone();
    let engine2 = engine;

    // Create two snapshots from the same initial state
    let snapshot1 = Snapshot::builder_for(table_url.clone()).build(engine1.as_ref())?;
    let snapshot2 = Snapshot::builder_for(table_url.clone()).build(engine2.as_ref())?;

    // Create two transactions from the same snapshot (simulating parallel transactions)
    let mut txn1 = begin_transaction_with(
        &helper,
        snapshot1,
        engine1.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Write,
        "transaction 1",
        true,
        |builder| builder,
    )?;
    let mut txn2 = begin_transaction_with(
        &helper,
        snapshot2,
        engine2.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Write,
        "transaction 2",
        true,
        |builder| builder,
    )?;

    // Prepare data for both transactions
    let data1 = RecordBatch::try_new(
        Arc::new(
            schema
                .as_ref()
                .try_into_arrow()
                .map_err(KernelError::from)?,
        ),
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
    )
    .map_err(KernelError::from)?;
    let data2 = RecordBatch::try_new(
        Arc::new(
            schema
                .as_ref()
                .try_into_arrow()
                .map_err(KernelError::from)?,
        ),
        vec![Arc::new(Int32Array::from(vec![4, 5]))],
    )
    .map_err(KernelError::from)?;

    // Write data for both transactions
    let write_context1 = txn1.write_state()?.write_context_builder().build()?;
    let write_context2 = txn2.write_state()?.write_context_builder().build()?;

    let metadata1 = engine1
        .write_parquet(&ArrowEngineData::new(data1), &write_context1)
        .await?;

    let metadata2 = engine2
        .write_parquet(&ArrowEngineData::new(data2), &write_context2)
        .await?;

    helper.stage_file_additions(&mut txn1, metadata1, &state)?;
    helper.stage_file_additions(&mut txn2, metadata2, &state)?;

    // Commit the first transaction - this should succeed
    let result1 = helper.commit(txn1, engine1.as_ref(), &FileSystemCommitter, &state)?;
    match result1 {
        CommitResult::Committed(committed) => {
            assert_eq!(
                committed.commit_version(),
                1,
                "First transaction should commit at version 1"
            );
        }
        CommitResult::Conflicted(conflicted) => {
            panic!(
                "First transaction should not conflict, got conflict at version {}",
                conflicted.conflict_version()
            );
        }
        CommitResult::Retryable(_) => {
            panic!("First transaction should not be retryable error");
        }
    }

    // Commit the second transaction - this should result in a conflict
    let result2 = helper.commit(txn2, engine2.as_ref(), &FileSystemCommitter, &state)?;
    match result2 {
        CommitResult::Committed(committed) => {
            panic!(
                "Second transaction should conflict, but got committed at version {}",
                committed.commit_version()
            );
        }
        CommitResult::Conflicted(conflicted) => {
            assert_eq!(
                conflicted.conflict_version(),
                1,
                "Conflict should be at version 1"
            );

            // TODO: In the future, we need to resolve conflicts and retry the commit
            // For now, we just verify that we got the conflict as expected
        }
        CommitResult::Retryable(_) => {
            panic!("Second transaction should not be retryable error");
        }
    }

    // Verify that the winning transaction is in the log and that it has the correct metadata
    verify_row_tracking_in_commit(
        &store,
        &table_url,
        1,       // commit to verify
        vec![0], // expected base row IDs
        2,       // expected high watermark
    )
    .await?;

    // Verify the data matches the winning transaction
    test_read(
        &ArrowEngineData::new(
            RecordBatch::try_new(
                Arc::new(
                    schema
                        .as_ref()
                        .try_into_arrow()
                        .map_err(KernelError::from)?,
                ),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))], /* Only data from winning
                                                                  * transaction */
            )
            .map_err(KernelError::from)?,
        ),
        &table_url,
        engine1,
    )?;

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_no_row_tracking_fields_without_feature(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // Setup
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_test_dir = tempdir().map_err(KernelError::from)?;
    let schema = schema_ref! { nullable "number": INTEGER };

    // Create a table without row tracking
    let tmp_test_dir_url = Url::from_directory_path(tmp_test_dir.path())
        .map_err(|_| KernelError::generic("Failed to convert directory path to URL"))?;
    let (store, engine, table_location) =
        engine_store_setup("test_no_row_tracking", Some(&tmp_test_dir_url));

    let table_url = create_table(
        store.clone(),
        table_location,
        schema.clone(),
        &[],
        true,
        vec![], // no reader features
        vec![], // no writer features
    )
    .await
    .map_err(|e| KernelError::generic(format!("Failed to create table: {e}")))?;

    let engine = Arc::new(engine);

    // Create data to append
    let data = generate_data(
        schema.clone(),
        [
            vec![int32_array(vec![1, 2, 3])],
            vec![int32_array(vec![4, 5, 6])],
        ],
    )?;

    // Write data to the table
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    // Verify that the commit does NOT contain row tracking fields
    let commit_url = table_url
        .join(&format!("_delta_log/{:020}.json", 1))
        .map_err(KernelError::from)?;
    let commit = store
        .get(&Path::from_url_path(commit_url.path()).map_err(KernelError::from)?)
        .await
        .map_err(KernelError::from)?;

    let parsed_actions: Vec<_> =
        Deserializer::from_slice(&commit.bytes().await.map_err(KernelError::from)?)
            .into_iter::<Value>()
            .try_collect()
            .map_err(KernelError::from)?;

    // Find all add actions and verify they don't have row tracking fields
    let add_actions: Vec<_> = parsed_actions
        .iter()
        .filter_map(|action| action.get("add"))
        .collect();

    // Ensure we have at least one add action to verify
    assert!(!add_actions.is_empty(), "Expected at least one add action");

    for add_action in add_actions {
        // Verify that row tracking fields are NOT present
        assert!(
            add_action.get("baseRowId").is_none(),
            "Add action should not have baseRowId field when row tracking is disabled"
        );
        assert!(
            add_action.get("defaultRowCommitVersion").is_none(),
            "Add action should not have defaultRowCommitVersion field when row tracking is disabled"
        );
    }

    // Verify that no domain metadata actions exist for row tracking
    let row_tracking_domain_metadata: Vec<_> = parsed_actions
        .iter()
        .filter_map(|action| {
            action.get("domainMetadata").and_then(|meta| {
                let domain = meta.get("domain")?;
                match domain.as_str() {
                    Some("delta.rowTracking") => Some(meta),
                    _ => None,
                }
            })
        })
        .collect();

    assert!(
        row_tracking_domain_metadata.is_empty(),
        "Should not have any row tracking domain metadata when row tracking is disabled"
    );

    Ok(())
}

fn read_row_id_scan(
    snapshot: Arc<Snapshot>,
    engine: Arc<dyn delta_kernel::Engine>,
) -> delta_kernel::Result<Vec<RecordBatch>> {
    read_row_tracking_scan(snapshot, engine, [MetadataColumnSpec::RowId])
}

fn read_row_commit_version_scan(
    snapshot: Arc<Snapshot>,
    engine: Arc<dyn delta_kernel::Engine>,
) -> delta_kernel::Result<Vec<RecordBatch>> {
    read_row_tracking_scan(snapshot, engine, [MetadataColumnSpec::RowCommitVersion])
}

/// Basic read: write one file with 3 rows, verify row IDs are sequential starting from 0.
#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_read_row_ids_basic(helper: impl TransactionTestHelper) -> delta_kernel::Result<()> {
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, _store) =
        setup_number_table(&tmp_dir, "test_read_row_ids_basic").await?;

    let data = generate_data(schema.clone(), [vec![int32_array(vec![10, 20, 30])]])?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let batches = read_row_id_scan(snapshot, engine)?;

    let mut row_ids = collect_row_ids(&batches);
    row_ids.sort_unstable();
    assert_eq!(row_ids, vec![0, 1, 2], "Row IDs must be sequential from 0");

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::none("none")]
#[case::name("name")]
#[case::id("id")]
/// Row-tracking metadata columns directly adjacent to partition columns should preserve their
/// scan-schema order.
fn generated_row_tracking_and_partition_columns_preserve_scan_schema_order(
    helper: impl TransactionTestHelper,
    #[case] column_mapping_mode: &str,
) -> delta_kernel::Result<()> {
    let table_schema = schema_ref! {
        nullable "value": INTEGER,
        nullable "part_a": STRING,
        nullable "part_b": STRING,
    };
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_features(
            FeatureSet::new()
                .column_mapping(column_mapping_mode)
                .row_tracking(),
        )
        .with_schema(table_schema)
        .with_partition_columns(["part_a", "part_b"])
        .with_data(1, 3)
        .build_in(&helper)?;

    let engine: Arc<dyn delta_kernel::Engine> = Arc::new(table.engine());
    let snapshot = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let snapshot_schema = snapshot.schema();
    let scan_schema = schema_ref! {
        (snapshot_schema.field("value").expect("value field not found").clone()),
        (StructField::create_metadata_column("row_id", MetadataColumnSpec::RowId)),
        (snapshot_schema.field("part_a").expect("part_a field not found").clone()),
        (StructField::create_metadata_column(
            "row_commit_version",
            MetadataColumnSpec::RowCommitVersion,
        )),
        (snapshot_schema.field("part_b").expect("part_b field not found").clone()),
    };
    let scan = snapshot.scan_builder().with_schema(scan_schema).build()?;
    let batches = read_scan(&scan, engine)?;

    let expected_names = ["value", "row_id", "part_a", "row_commit_version", "part_b"];
    let mut row_ids = Vec::new();
    let mut row_commit_versions = Vec::new();
    let mut part_a_values = Vec::new();
    let mut part_b_values = Vec::new();
    for batch in batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            expected_names,
        );
        row_ids.extend(
            batch
                .column_by_name("row_id")
                .expect("row_id column not found")
                .as_primitive::<Int64Type>()
                .iter()
                .map(|value| value.expect("row_id must not be null")),
        );
        row_commit_versions.extend(
            batch
                .column_by_name("row_commit_version")
                .expect("row_commit_version column not found")
                .as_primitive::<Int64Type>()
                .iter()
                .map(|value| value.expect("row_commit_version must not be null")),
        );
        part_a_values.extend(
            batch
                .column_by_name("part_a")
                .expect("part_a column not found")
                .as_string::<i32>()
                .iter()
                .map(|value| value.expect("part_a must not be null").to_string()),
        );
        part_b_values.extend(
            batch
                .column_by_name("part_b")
                .expect("part_b column not found")
                .as_string::<i32>()
                .iter()
                .map(|value| value.expect("part_b must not be null").to_string()),
        );
    }

    assert_eq!(row_ids, [0, 1, 2]);
    assert_eq!(row_commit_versions, [1, 1, 1]);
    assert_eq!(part_a_values, ["part_1000"; 3]);
    assert_eq!(part_b_values, ["part_1000"; 3]);

    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RowTrackingTestCase {
    Enabled,
    Unsupported,
    Supported,
    Suspended,
}

impl RowTrackingTestCase {
    fn create_table_properties(self) -> &'static [(&'static str, &'static str)] {
        match self {
            // Create-table rejects suspension, so suspend this case after writing.
            Self::Enabled | Self::Suspended => &[("delta.enableRowTracking", "true")],
            Self::Supported => &[("delta.feature.rowTracking", "supported")],
            Self::Unsupported => &[],
        }
    }
}

#[apply(test_all_txn_modes)]
#[case::enabled(RowTrackingTestCase::Enabled)]
#[case::unsupported(RowTrackingTestCase::Unsupported)]
#[case::supported(RowTrackingTestCase::Supported)]
#[case::suspended(RowTrackingTestCase::Suspended)]
#[tokio::test]
async fn test_read_row_commit_versions_use_add_action_defaults(
    helper: impl TransactionTestHelper,
    #[case] test_case: RowTrackingTestCase,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! { nullable "number": INTEGER };
    let table_url = Url::from_directory_path(&table_path)
        .map_err(|_| KernelError::generic("Failed to convert table path to URL"))?;
    create_table_and_load_snapshot(
        &helper,
        &table_path,
        schema.clone(),
        engine.as_ref(),
        test_case.create_table_properties(),
    )?;

    let first_commit = generate_data(schema.clone(), [vec![int32_array(vec![10, 20])]])?;
    write_data_to_table(&helper, &table_url, engine.clone(), first_commit)
        .await?
        .unwrap_committed();
    let second_commit = generate_data(schema, [vec![int32_array(vec![30])]])?;
    write_data_to_table(&helper, &table_url, engine.clone(), second_commit)
        .await?
        .unwrap_committed();

    let snapshot = if test_case == RowTrackingTestCase::Suspended {
        set_table_properties(
            &table_path,
            &table_url,
            engine.as_ref(),
            2, /* current_version */
            &[
                ("delta.enableRowTracking", "false"),
                ("delta.rowTrackingSuspended", "true"),
            ],
        )?
    } else {
        Snapshot::builder_for(table_url).build(engine.as_ref())?
    };
    let batches = read_row_commit_version_scan(snapshot, engine);
    if test_case != RowTrackingTestCase::Enabled {
        assert_result_error_with_message(
            batches,
            "Row commit versions are not enabled on this table",
        );
        return Ok(());
    }

    let mut actual = HashMap::new();
    for batch in batches? {
        let numbers = batch
            .column_by_name("number")
            .expect("number column not found")
            .as_primitive::<Int32Type>();
        let row_commit_versions = batch
            .column_by_name("row_commit_version")
            .expect("row_commit_version column not found")
            .as_primitive::<Int64Type>();
        for row in 0..batch.num_rows() {
            assert!(
                !actual.contains_key(&numbers.value(row)),
                "duplicate number {}",
                numbers.value(row)
            );
            actual.insert(numbers.value(row), row_commit_versions.value(row));
        }
    }

    assert_eq!(actual, HashMap::from([(10, 1), (20, 1), (30, 2)]));
    Ok(())
}

#[tokio::test]
async fn test_read_row_commit_versions_prefer_materialized_values() -> delta_kernel::Result<()> {
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let (_schema, table_url, engine, store) =
        setup_number_table(&tmp_dir, "test_read_materialized_row_commit_versions").await?;
    let materialized_column_name = get_materialized_row_tracking_column_names(&table_url, 0)?
        .row_commit_version_column_name
        .ok_or_else(|| {
            KernelError::generic("Materialized Row Commit Version column name not found")
        })?;
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("number", ArrowDataType::Int32, true),
            Field::new(&materialized_column_name, ArrowDataType::Int64, true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![10, 20])),
            Arc::new(Int64Array::from(vec![Some(7), None])),
        ],
    )
    .map_err(KernelError::from)?;
    let parquet_bytes = record_batch_to_bytes(&batch);
    let parquet_size = parquet_bytes.len();
    let data_path = "materialized-row-commit-versions.parquet";
    let data_url = table_url.join(data_path).map_err(KernelError::from)?;
    store
        .put(
            &Path::from_url_path(data_url.path()).map_err(KernelError::from)?,
            parquet_bytes.into(),
        )
        .await
        .map_err(KernelError::from)?;
    add_commit(
        table_url.as_str(),
        store.as_ref(),
        1,
        format!(
            r#"{{"domainMetadata":{{"domain":"delta.rowTracking","configuration":"{{\"rowIdHighWaterMark\":1}}","removed":false}}}}
{{"add":{{"path":"{data_path}","partitionValues":{{}},"size":{},"modificationTime":0,"dataChange":true,"baseRowId":0,"defaultRowCommitVersion":1}}}}"#,
            parquet_size
        ),
    )
    .await?;

    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let batches = read_row_commit_version_scan(snapshot, engine)?;
    let mut actual = HashMap::new();
    for batch in batches {
        let numbers = batch
            .column_by_name("number")
            .expect("number column not found")
            .as_primitive::<Int32Type>();
        let row_commit_versions = batch
            .column_by_name("row_commit_version")
            .expect("row_commit_version column not found")
            .as_primitive::<Int64Type>();
        for row in 0..batch.num_rows() {
            actual.insert(numbers.value(row), row_commit_versions.value(row));
        }
    }

    assert_eq!(actual, HashMap::from([(10, 7), (20, 1)]));
    Ok(())
}

/// Collects `(number, value)` pairs, where `value` comes from `column_name`.
fn collect_number_to_column(batches: &[RecordBatch], column_name: &str) -> HashMap<i32, i64> {
    let mut map = HashMap::new();
    for batch in batches {
        let numbers = batch
            .column_by_name("number")
            .expect("number column not found")
            .as_primitive::<Int32Type>();
        let values = batch
            .column_by_name(column_name)
            .unwrap_or_else(|| panic!("{column_name} column not found"))
            .as_primitive::<Int64Type>();
        for i in 0..batch.num_rows() {
            map.insert(numbers.value(i), values.value(i));
        }
    }
    map
}

/// A deletion vector must not change surviving rows' stable Row IDs or Row Commit Versions.
#[apply(test_all_txn_modes)]
#[case::middle(&[4, 5, 6])]
#[case::first(&[0, 1, 2])]
#[case::last(&[7, 8, 9])]
#[case::first_and_last(&[0, 1, 8, 9])]
#[case::first_middle_last(&[0, 4, 5, 9])]
#[tokio::test]
async fn test_read_row_tracking_metadata_stable_across_deletion_vector_update(
    helper: impl TransactionTestHelper,
    #[case] deleted_indexes: &[u64],
    #[values(false, true)] compact: bool,
    #[values(MetadataColumnSpec::RowId, MetadataColumnSpec::RowCommitVersion)]
    metadata_column: MetadataColumnSpec,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) = setup_number_table_with_features(
        &tmp_dir,
        "test_read_row_tracking_metadata_stable_across_dv",
        &["deletionVectors"],
        &[],
    )
    .await?;

    // Write a single file with 10 rows: values 100..=109 at physical indexes 0..=9
    let data = generate_data(
        schema.clone(),
        [vec![int32_array((100..110).collect::<Vec<_>>())]],
    )?;
    write_data_to_table(&helper, &table_url, engine.clone(), data)
        .await?
        .unwrap_committed();

    let column_name = metadata_column.text_value();
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let before = collect_number_to_column(
        &read_row_tracking_scan(snapshot.clone(), engine.clone(), [metadata_column])?,
        column_name,
    );
    let expected_before = (100..110)
        .map(|value| {
            let metadata_value = if metadata_column == MetadataColumnSpec::RowId {
                i64::from(value - 100)
            } else {
                1
            };
            (value, metadata_value)
        })
        .collect::<HashMap<_, _>>();
    assert_eq!(
        before, expected_before,
        "{column_name} values must match before deletion"
    );

    // The original Add's row-tracking fields, to confirm they survive the DV update unchanged.
    let v1_adds = read_actions_from_commit(&table_url, 1, "add")?;
    let original_add = &v1_adds[0];
    let original_base_row_id = original_add["baseRowId"].as_i64();
    let original_default_row_commit_version = original_add["defaultRowCommitVersion"].as_i64();
    assert_eq!(original_base_row_id, Some(0));
    assert_eq!(original_default_row_commit_version, Some(1));

    // Apply a deletion vector that removes the parameterized physical indexes (value v sits at
    // physical index v - 100).
    let mut dv = KernelDeletionVector::new();
    dv.add_deleted_row_indexes(deleted_indexes.iter().copied());
    let mut txn = create_dv_update_transaction(&helper, &table_url, engine.as_ref())?;
    let write_context = txn.write_state()?.write_context_builder().build()?;
    let dv_descriptor = write_deletion_vector_to_store(&store, &write_context, dv, "").await?;

    let file_path = read_add_infos(snapshot.as_ref(), engine.as_ref())?[0]
        .path
        .clone();
    helper.update_deletion_vectors(
        &mut txn,
        HashMap::from([(file_path, dv_descriptor)]),
        get_scan_files(snapshot.clone(), engine.as_ref())?
            .into_iter()
            .map(Ok),
        &state,
    )?;
    txn.ack_row_tracking_preservation();
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    if compact {
        write_compaction_from_commits(table_url.as_str(), store.as_ref(), 1, 2).await?;
    }

    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let after = collect_number_to_column(
        &read_row_tracking_scan(snapshot, engine.clone(), [metadata_column])?,
        column_name,
    );

    let expected_survivors: HashMap<i32, i64> = (100..110)
        .filter(|value| {
            !deleted_indexes
                .contains(&u64::try_from(value - 100).expect("test values must be at least 100"))
        })
        .map(|value| (value, expected_before[&value]))
        .collect();
    assert_eq!(
        after, expected_survivors,
        "surviving rows must keep their original {column_name} values"
    );

    // The DV update must preserve the original row-tracking fields on the rewritten Add.
    let v2_adds = read_actions_from_commit(&table_url, 2, "add")?;
    let updated_add = &v2_adds[0];
    assert_eq!(updated_add["baseRowId"].as_i64(), original_base_row_id);
    assert_eq!(
        updated_add["defaultRowCommitVersion"].as_i64(),
        original_default_row_commit_version,
    );

    Ok(())
}

/// Multiple files in one commit: each file's row IDs start at its baseRowId with no overlap.
#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_read_row_ids_multiple_files_one_commit(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, _store) =
        setup_number_table(&tmp_dir, "test_read_row_ids_multiple_files").await?;

    // Two files: 3 rows (baseRowId=0) and 4 rows (baseRowId=3).
    let data = generate_data(
        schema.clone(),
        [
            vec![int32_array(vec![1, 2, 3])],
            vec![int32_array(vec![4, 5, 6, 7])],
        ],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let batches = read_row_id_scan(snapshot, engine)?;

    let mut all_ids = collect_row_ids(&batches);
    all_ids.sort_unstable();

    // 7 rows total, IDs must be 0..=6 with no duplicates.
    assert_eq!(
        all_ids,
        (0i64..7).collect::<Vec<_>>(),
        "Row IDs must be non-overlapping across files"
    );

    // Each batch's IDs must form a contiguous block starting at its baseRowId.
    for batch in &batches {
        let ids: Vec<i64> = batch
            .column_by_name("row_id")
            .expect("row_id column not found")
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();
        let min = *ids.iter().min().unwrap();
        let expected = (min..min + ids.len() as i64).collect::<Vec<_>>();
        assert_eq!(ids, expected, "IDs within a file must be contiguous");
    }

    Ok(())
}

/// Multiple commits: row IDs are globally unique and monotonically increasing across commits.
#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_read_row_ids_multiple_commits(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, _store) =
        setup_number_table(&tmp_dir, "test_read_row_ids_multiple_commits").await?;

    // Commit 1: 3 rows -> IDs 0, 1, 2.
    let data1 = generate_data(schema.clone(), [vec![int32_array(vec![1, 2, 3])]])?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data1)
            .await?
            .is_committed()
    );

    // Commit 2: 2 rows -> IDs 3, 4.
    let data2 = generate_data(schema.clone(), [vec![int32_array(vec![4, 5])]])?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data2)
            .await?
            .is_committed()
    );

    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let batches = read_row_id_scan(snapshot, engine)?;

    let mut all_ids = collect_row_ids(&batches);
    all_ids.sort_unstable();

    // 5 rows total, IDs must be 0..=4 with no duplicates or gaps.
    assert_eq!(
        all_ids,
        vec![0, 1, 2, 3, 4],
        "Row IDs must be globally unique and monotonically increasing across commits"
    );

    Ok(())
}

/// Row IDs and Row Commit Versions survive a checkpoint, and Row IDs from later writes continue
/// from the high watermark.
///
/// Uses a multi-threaded runtime and `TokioMultiThreadExecutor` for checkpoint because
/// `checkpoint()` consumes a lazy iterator inside a `block_on()` future where each item read
/// triggers another `block_on()`. With `TokioBackgroundExecutor` this causes nested blocking on
/// the same background thread (deadlock). `TokioMultiThreadExecutor` uses `block_in_place()`
/// instead, which requires a multi-threaded runtime to delegate work to other workers.
/// Writes use the standard `TokioBackgroundExecutor` engine, matching all other tests in this file.
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_read_row_tracking_values_after_checkpoint(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, _store) =
        setup_number_table(&tmp_dir, "test_read_row_ids_after_checkpoint").await?;

    // Write 3 rows -> IDs 0, 1, 2.
    let data = generate_data(schema.clone(), [vec![int32_array(vec![1, 2, 3])]])?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    // Checkpoint at version 1. Uses TokioMultiThreadExecutor to avoid the nested block_on
    // deadlock that occurs with TokioBackgroundExecutor during checkpoint's lazy I/O.
    let mt_engine = create_default_engine_mt_executor(&table_url)?;
    let snapshot = Snapshot::builder_for(table_url.clone()).build(mt_engine.as_ref())?;
    snapshot.checkpoint(mt_engine.as_ref(), None)?;

    // Fresh snapshot loaded from the checkpoint must return the same row IDs.
    let fresh_snapshot = Snapshot::builder_for(table_url.clone()).build(mt_engine.as_ref())?;
    let batches = read_row_id_scan(fresh_snapshot.clone(), mt_engine.clone())?;

    let mut ids_after_ckpt = collect_row_ids(&batches);
    ids_after_ckpt.sort_unstable();
    assert_eq!(
        ids_after_ckpt,
        vec![0, 1, 2],
        "Row IDs must be unchanged after loading from checkpoint"
    );

    let row_commit_version_batches =
        read_row_commit_version_scan(fresh_snapshot, mt_engine.clone())?;
    assert!(!row_commit_version_batches.is_empty());
    for batch in row_commit_version_batches {
        let row_commit_versions = batch
            .column_by_name("row_commit_version")
            .expect("row_commit_version column not found")
            .as_primitive::<Int64Type>();
        assert!(row_commit_versions.iter().all(|version| version == Some(1)));
    }

    // Write 2 more rows -> must continue from watermark, no resets or duplicates.
    let data2 = generate_data(schema.clone(), [vec![int32_array(vec![4, 5])]])?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data2)
            .await?
            .is_committed()
    );

    let snapshot2 = Snapshot::builder_for(table_url.clone()).build(mt_engine.as_ref())?;
    let batches2 = read_row_id_scan(snapshot2, mt_engine)?;

    let mut all_ids = collect_row_ids(&batches2);
    all_ids.sort_unstable();
    assert_eq!(
        all_ids,
        vec![0, 1, 2, 3, 4],
        "Row IDs must continue from the high watermark after checkpoint with no resets or duplicates"
    );

    Ok(())
}

/// Row IDs coexist with row index: both columns are correct when requested together.
///
/// Row index is file-local (resets to 0 per file); row ID is global (baseRowId + row_index).
#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_read_row_ids_coexist_with_row_index(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, _store) =
        setup_number_table(&tmp_dir, "test_read_row_ids_coexist_with_row_index").await?;

    // Two files: 3 rows (baseRowId=0) and 2 rows (baseRowId=3).
    let data = generate_data(
        schema.clone(),
        [
            vec![int32_array(vec![1, 2, 3])],
            vec![int32_array(vec![4, 5])],
        ],
    )?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data)
            .await?
            .is_committed()
    );

    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let scan_schema = Arc::new(
        snapshot
            .schema()
            .add_metadata_column("row_id", MetadataColumnSpec::RowId)?
            .add_metadata_column("row_index", MetadataColumnSpec::RowIndex)?,
    );
    let scan = snapshot.scan_builder().with_schema(scan_schema).build()?;
    let batches = read_scan(&scan, engine)?;

    for batch in &batches {
        assert_eq!(
            batch.num_columns(),
            3,
            "Expected number | row_id | row_index"
        );

        let row_ids: Vec<i64> = batch
            .column_by_name("row_id")
            .expect("row_id column not found")
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();
        let row_indexes: Vec<i64> = batch
            .column_by_name("row_index")
            .expect("row_index column not found")
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();

        let n = batch.num_rows() as i64;

        // Row index is file-local: always 0..n.
        assert_eq!(
            row_indexes,
            (0..n).collect::<Vec<_>>(),
            "Row index must reset to 0 for each file"
        );

        // Row ID = baseRowId + row_index. Since row_index starts at 0, the minimum row ID in
        // this batch is the baseRowId, and IDs within the batch must be contiguous.
        let base = *row_ids.iter().min().unwrap();
        assert_eq!(
            row_ids,
            (base..base + n).collect::<Vec<_>>(),
            "Row IDs within a file must equal baseRowId + row_index"
        );
    }

    // All row IDs across both files must cover 0..=4 with no duplicates.
    let mut all_ids = collect_row_ids(&batches);
    all_ids.sort_unstable();
    assert_eq!(
        all_ids,
        vec![0, 1, 2, 3, 4],
        "Row IDs must be globally unique when coexisting with row index"
    );

    Ok(())
}

/// After log compaction, row IDs and original row commit versions are preserved.
///
/// Writes data across two commits, compacts a version interval, loads a fresh snapshot,
/// and verifies that row IDs still read back
/// correctly through the scan path. This ensures that `baseRowId` and row-tracking domain
/// metadata survive compaction without being dropped or corrupted.
#[apply(test_all_txn_modes)]
#[case::full_history(0, 2)]
#[case::with_tail(0, 1)]
#[case::with_base(1, 2)]
#[tokio::test]
async fn test_read_row_ids_after_log_compaction(
    helper: impl TransactionTestHelper,
    #[case] start: Version,
    #[case] end: Version,
) -> delta_kernel::Result<()> {
    let _ = tracing_subscriber::fmt::try_init();
    let tmp_dir = tempdir().map_err(KernelError::from)?;
    let (schema, table_url, engine, store) =
        setup_number_table(&tmp_dir, "test_read_row_ids_after_log_compaction").await?;

    // Commit 1: 3 rows -> IDs 0, 1, 2.
    let data1 = generate_data(schema.clone(), [vec![int32_array(vec![1, 2, 3])]])?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data1)
            .await?
            .is_committed()
    );

    // Commit 2: 2 rows -> IDs 3, 4.
    let data2 = generate_data(schema.clone(), [vec![int32_array(vec![4, 5])]])?;
    assert!(
        write_data_to_table(&helper, &table_url, engine.clone(), data2)
            .await?
            .is_committed()
    );

    #[cfg(feature = "declarative-plans")]
    {
        let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
        write_log_compaction(&snapshot, engine.as_ref(), store.clone(), start, end)?;
    }
    #[cfg(not(feature = "declarative-plans"))]
    write_compaction_from_commits(table_url.as_str(), store.as_ref(), start, end).await?;

    let fresh_snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let scan_batches = read_row_tracking_scan(
        fresh_snapshot,
        engine,
        [
            MetadataColumnSpec::RowId,
            MetadataColumnSpec::RowCommitVersion,
        ],
    )?;
    #[rustfmt::skip]
    let expected = [
        "+--------+--------+--------------------+",
        "| number | row_id | row_commit_version |",
        "+--------+--------+--------------------+",
        "| 1      | 0      | 1                  |",
        "| 2      | 1      | 1                  |",
        "| 3      | 2      | 1                  |",
        "| 4      | 3      | 2                  |",
        "| 5      | 4      | 2                  |",
        "+--------+--------+--------------------+",
    ];
    test_utils::assert_batches_sorted_eq!(expected.as_slice(), &scan_batches);

    Ok(())
}
