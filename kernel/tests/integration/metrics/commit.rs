//! Metrics tests for `Transaction::commit`.
//!
//! Each test builds a table, attaches a metrics reporter, runs a commit, and asserts the
//! commit metrics a real connector would observe.

use std::sync::{Arc, Mutex};

use delta_kernel::Snapshot;
use delta_kernel::arrow::array::Int32Array;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::metrics::{MetricEvent, MetricsReporter, TableType, TransactionCommitSuccess};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::schema::{DataType, StructField, schema_ref};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::{CommitResult, UpdateTableOperation};
use rstest::rstest;
use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
use test_utils::rstest_reuse::apply;
use test_utils::{
    CapturingReporter, TransactionTestHelper, add_file_metadata, assert_result_error_with_message,
    begin_transaction_with, engine_store_setup, insert_data, insert_data_with_in,
    install_thread_local_metrics_reporter, test_table_setup_mt,
};
use url::Url;

use super::table_type::{create_simple_table, make_committer};
use super::{measuring_engine, simple_schema};
use crate::common::write_utils::{
    create_dv_table_with_files, get_scan_files, sequential_dv_descriptors,
};

/// Reporter that keeps the last `TransactionCommitSuccess` for field-level assertions.
#[derive(Debug, Default)]
struct LastCommitSuccess(Mutex<Option<TransactionCommitSuccess>>);

impl MetricsReporter for LastCommitSuccess {
    fn report(&self, event: MetricEvent) {
        if let MetricEvent::TransactionCommitSuccess(success) = event {
            *self.0.lock().unwrap() = Some(success);
        }
    }
}

impl LastCommitSuccess {
    /// Returns the last captured commit-success event, panicking if none was recorded.
    fn take_success(&self) -> TransactionCommitSuccess {
        self.0
            .lock()
            .unwrap()
            .clone()
            .expect("commit success event")
    }
}

fn setup_empty_table(
    helper: &impl TransactionTestHelper,
) -> delta_kernel::Result<(tempfile::TempDir, Url)> {
    let state = helper.new_state(None);
    let (temp_dir, table_path, setup_engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let txn = helper.build_txn(
        create_table(&table_path, simple_schema(), "Test/1.0", true),
        setup_engine.as_ref(),
    )?;
    helper
        .commit(txn, setup_engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();
    Ok((temp_dir, table_url))
}

// Declarative commits write JSON through the plan executor, bypassing the metered handler.
#[apply(test_utils::skip_declarative)]
#[tokio::test]
async fn default_engine_append_reports_only_the_json_handler_write(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // GIVEN: an in-memory table with a reporter installed after table creation.
    let (_, engine, url) = engine_store_setup("write_metrics", None);
    create_simple_table(
        &helper,
        &engine,
        url.as_str(),
        false, /* catalog_managed */
    )?;
    let snapshot = Snapshot::builder_for(&url).build(&engine)?;
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    // WHEN: insert_data writes a Parquet file with the async helper and commits the JSON log.
    let (result, _) = insert_data(
        &helper,
        snapshot,
        &Arc::new(engine),
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .await?;
    result.unwrap_committed();

    // THEN: only the JSON write goes through a metered format handler.
    let writes: Vec<_> = reporter
        .events()
        .into_iter()
        .filter(|event| {
            matches!(
                event,
                MetricEvent::JsonWriteCompleted(_) | MetricEvent::ParquetWriteCompleted(_)
            )
        })
        .collect();
    let [MetricEvent::JsonWriteCompleted(write)] = writes.as_slice() else {
        panic!("expected one JSON write and no Parquet handler write: {writes:?}");
    };
    assert_ne!(write.ctx.operation_id.as_bytes(), [0; 16]);
    assert!(write.bytes_written.is_some_and(|size| size > 0));
    Ok(())
}

// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[case::write_append("WRITE", true, false)]
#[case::custom_insert("INSERT", true, false)]
#[case::blind_append("WRITE", true, true)]
#[case::optimize_no_data_change("OPTIMIZE", false, false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_append_emits_success_metrics(
    helper: impl TransactionTestHelper,
    #[case] operation: &str,
    #[case] data_change: bool,
    #[case] is_blind_append: bool,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_url) = setup_empty_table(&helper)?;
    let reporter = Arc::new(LastCommitSuccess::default());
    let engine = Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let snap = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    let (result, _) = insert_data_with_in(
        &helper,
        snap,
        &engine,
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        Box::new(FileSystemCommitter::new()),
        operation,
        data_change,
        is_blind_append,
    )
    .await?;
    result.unwrap_committed();

    let success = reporter.take_success();
    assert_eq!(success.table_type, TableType::PathBased);
    assert_eq!(success.commit_version, 1);
    assert_eq!(success.num_add_files, 1);
    assert!(success.add_files_bytes > 0);
    assert_eq!(success.num_remove_files, 0);
    assert_eq!(success.remove_files_bytes, 0);
    assert_eq!(success.operation.as_deref(), Some(operation));
    assert_eq!(success.data_change, data_change);
    assert_eq!(success.is_blind_append, is_blind_append);
    assert!(success.total_duration >= success.prepare_duration + success.committer_duration);
    Ok(())
}

// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_update_commit_preserves_explicit_data_change(
    helper: impl TransactionTestHelper,
    #[values(false, true)] data_change: bool,
    #[values(false, true)] schema_change: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_url) = setup_empty_table(&helper)?;
    let reporter = Arc::new(LastCommitSuccess::default());
    let engine = Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let snapshot = Snapshot::builder_for(&table_url).build(engine.as_ref())?;
    let mut builder =
        snapshot.update_table(UpdateTableOperation::Write, "test-engine", data_change);
    if schema_change {
        builder = builder.add_column(StructField::nullable("added", DataType::STRING));
    }
    let txn = helper.build_txn(builder, engine.as_ref())?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let success = reporter.take_success();
    assert_eq!(success.data_change, data_change);
    assert_eq!(success.operation.as_deref(), Some("WRITE"));
    assert_eq!(success.commit_version, 1);
    assert_eq!(success.num_add_files, 0);
    assert_eq!(success.num_remove_files, 0);
    let fresh = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(fresh.schema().contains("added"), schema_change);
    Ok(())
}

// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_reports_added_file_count_not_batch_count(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    // Two batches of two files each must report four added files.
    let (_temp_dir, table_url) = setup_empty_table(&helper)?;
    let reporter = Arc::new(LastCommitSuccess::default());
    let engine = Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let snap = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    let mut txn = begin_transaction_with(
        &helper,
        snap,
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?;
    let batches = vec![
        vec![
            ("f0.parquet", 1024, 1_000_000, Some(3)),
            ("f1.parquet", 1124, 1_000_001, Some(3)),
        ],
        vec![
            ("f2.parquet", 1224, 1_000_002, Some(3)),
            ("f3.parquet", 1324, 1_000_003, Some(3)),
        ],
    ];
    for batch in batches {
        let metadata = add_file_metadata(&txn, batch)?;
        helper.stage_file_additions(&mut txn, metadata, &state)?;
    }
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let success = reporter.take_success();
    assert_eq!(success.num_add_files, 4);
    Ok(())
}

/// Sets the correlation id on the create-table builder and checks it reaches the commit metric.
// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_success_carries_correlation_id(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, setup_engine) = test_table_setup_mt()?;
    let reporter = Arc::new(LastCommitSuccess::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    let txn = helper.build_txn(
        create_table(&table_path, simple_schema(), "Test/1.0", true)
            .with_correlation_id("commit-req-1"),
        setup_engine.as_ref(),
    )?;
    helper
        .commit(txn, setup_engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let success = reporter.take_success();
    assert_eq!(success.commit_version, 0);
    assert_eq!(success.ctx.correlation_id.as_deref(), Some("commit-req-1"));
    Ok(())
}

/// A correlation id set on the create-table *builder* (rather than on the `Transaction` it
/// produces) reaches the commit metric event, and an empty id is treated as unset. This is the
/// builder-level setter added in issue #2833.
// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[case::with_id(Some("create-req-1"), Some("create-req-1"))]
#[case::without_id(None, None)]
#[case::empty_id_is_unset(Some(""), None)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_table_builder_carries_correlation_id(
    helper: impl TransactionTestHelper,
    #[case] correlation_id: Option<&str>,
    #[case] expected: Option<&str>,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let reporter = Arc::new(LastCommitSuccess::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    let mut builder = create_table(&table_path, simple_schema(), "Test/1.0", true);
    if let Some(id) = correlation_id {
        builder = builder.with_correlation_id(id);
    }
    let txn = helper.build_txn(builder, engine.as_ref())?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let success = reporter.take_success();
    assert_eq!(success.commit_version, 0);
    assert_eq!(success.ctx.correlation_id.as_deref(), expected);
    Ok(())
}

/// A correlation id set before schema operations reaches the ALTER commit metric event.
/// An empty id is treated as unset.
// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[case::with_id(Some("alter-req-1"), Some("alter-req-1"))]
#[case::without_id(None, None)]
#[case::empty_id_is_unset(Some(""), None)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alter_table_builder_carries_correlation_id(
    helper: impl TransactionTestHelper,
    #[case] correlation_id: Option<&str>,
    #[case] expected: Option<&str>,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let txn = helper.build_txn(
        create_table(&table_path, simple_schema(), "Test/1.0", true),
        engine.as_ref(),
    )?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    // Install the reporter after the create commit so the captured event is the alter commit.
    let reporter = Arc::new(LastCommitSuccess::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let mut builder = snapshot.update_table(UpdateTableOperation::AlterTable, "test-engine", false);
    if let Some(id) = correlation_id {
        builder = builder.with_correlation_id(id);
    }
    let txn = helper.build_txn(
        builder.add_column(StructField::nullable("extra", DataType::STRING)),
        engine.as_ref(),
    )?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let success = reporter.take_success();
    assert_eq!(success.commit_version, 1);
    assert_eq!(success.ctx.correlation_id.as_deref(), expected);
    assert!(!success.data_change);
    Ok(())
}

// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_conflict_emits_conflict_metric(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // GIVEN a table at v0 (00.json) and a snapshot pinned to it.
    let (_temp_dir, table_url) = setup_empty_table(&helper)?;
    let (engine, reporter, _guard) = measuring_engine(Arc::new(LocalFileSystem::new()));
    let engine = Arc::new(engine);
    let snap = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    reporter.reset();
    // WHEN a first append commits against that snapshot, advancing the table to v1 (01.json).
    let (result, _) = insert_data(
        &helper,
        snap.clone(),
        &engine,
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .await?;
    result.unwrap_committed();
    // AND a second append reuses the SAME v0 snapshot, so it also targets v1 (already written).
    let (result, _) = insert_data(
        &helper,
        snap,
        &engine,
        vec![Arc::new(Int32Array::from(vec![2]))],
    )
    .await?;

    // THEN the second commit conflicts and emits exactly one conflict metric.
    assert!(matches!(result, CommitResult::Conflicted(_)));
    assert_eq!(reporter.transaction_commits.get(), 1);
    assert_eq!(reporter.commit_conflicts.get(), 1);
    assert_eq!(reporter.commit_errors.get(), 0);
    Ok(())
}

// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[case::path_based(false)]
#[case::catalog_managed(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_success_carries_table_type(
    helper: impl TransactionTestHelper,
    #[case] catalog_managed: bool,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    create_simple_table(&helper, engine.as_ref(), &table_path, catalog_managed)?;

    let reporter = Arc::new(LastCommitSuccess::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    let builder = Snapshot::builder_for(table_url);
    let builder = if catalog_managed {
        builder.with_max_catalog_version(0)
    } else {
        builder
    };
    let snapshot = builder.build(engine.as_ref())?;
    let (result, _) = insert_data_with_in(
        &helper,
        snapshot,
        &engine,
        vec![Arc::new(Int32Array::from(vec![1]))],
        make_committer(catalog_managed),
        "WRITE",
        /* data_change */ true,
        /* is_blind_append */ false,
    )
    .await?;
    result.unwrap_committed();

    let success = reporter.take_success();
    assert_eq!(
        success.table_type,
        TableType::from_catalog_managed(catalog_managed)
    );
    Ok(())
}

// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dv_staging_error_preserves_commit_metrics(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };
    let file_names = &["file0.parquet", "file1.parquet", "file2.parquet"];
    let (store, engine, table_url, file_paths) =
        create_dv_table_with_files(&helper, "dv_metrics_table", schema, &[], file_names).await?;
    let state = helper.new_state(Some(store));

    let reporter = Arc::new(LastCommitSuccess::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let mut txn = begin_transaction_with(
        &helper,
        snapshot.clone(),
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Update,
        "test-engine",
        true,
        |builder| builder,
    )?;

    let mut paths_with_unmatched = file_paths.clone();
    paths_with_unmatched.push("missing.parquet".to_string());
    let mut scan_files = get_scan_files(snapshot.clone(), engine.as_ref())?;
    assert_result_error_with_message(
        helper.update_deletion_vectors(
            &mut txn,
            sequential_dv_descriptors(&paths_with_unmatched),
            scan_files.drain(..).map(Ok),
            &state,
        ),
        "Number of matched DV files does not match number of new DV descriptors: 3 != 4",
    );

    // A failed call with an unmatched path must not contribute its three matched files.
    let mut scan_files = get_scan_files(snapshot, engine.as_ref())?;
    let dv_map = sequential_dv_descriptors(&file_paths);
    helper.update_deletion_vectors(&mut txn, dv_map, scan_files.drain(..).map(Ok), &state)?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let success = reporter.take_success();
    assert_eq!(success.num_dv_updates, 3);
    Ok(())
}

// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_dv_update_reports_updated_file_count_not_batch_count(
    helper: impl TransactionTestHelper,
    #[values(false, true)] include_unmatched: bool,
) -> delta_kernel::Result<()> {
    // GIVEN: one scan batch contains all three files.
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };
    let file_names = &["file0.parquet", "file1.parquet", "file2.parquet"];
    let (store, engine, table_url, file_paths) =
        create_dv_table_with_files(&helper, "dv_metrics_table", schema, &[], file_names).await?;
    let state = helper.new_state(Some(store));

    let reporter = Arc::new(LastCommitSuccess::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    let snapshot = Snapshot::builder_for(&table_url).build(engine.as_ref())?;
    let mut txn = begin_transaction_with(
        &helper,
        snapshot.clone(),
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Update,
        "test-engine",
        true,
        |builder| builder,
    )?;

    // WHEN: a single update requests a DV for each file and optionally one absent path.
    let mut requested = file_paths;
    if include_unmatched {
        requested.push("missing.parquet".into());
    }
    let files = get_scan_files(snapshot.clone(), engine.as_ref())?;
    let result = helper
        .update_deletion_vectors(
            &mut txn,
            sequential_dv_descriptors(&requested),
            files.into_iter().map(Ok),
            &state,
        )
        .and_then(|()| helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state));

    // THEN: an unmatched request fails before publication. A valid commit reports three files.
    if include_unmatched {
        result.expect_err("unmatched DV update must fail before publication");
        let latest = Snapshot::builder_for(table_url).build(engine.as_ref())?;
        assert_eq!(latest.version(), snapshot.version());
        assert!(reporter.0.lock().unwrap().is_none());
    } else {
        result?.unwrap_committed();
        assert_eq!(reporter.take_success().num_dv_updates, 3);
    }
    Ok(())
}

// Declarative commits do not emit transaction metrics.
#[apply(test_utils::skip_declarative)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_dv_update_accumulates_file_count_across_calls(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // Both staged batches contribute to num_dv_updates in the commit report.
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };
    let file_names = &["file0.parquet", "file1.parquet"];
    let (store, engine, table_url, file_paths) = create_dv_table_with_files(
        &helper,
        "dv_metrics_multi_call_table",
        schema,
        &[],
        file_names,
    )
    .await?;
    let state = helper.new_state(Some(store));

    let reporter = Arc::new(LastCommitSuccess::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let mut txn = begin_transaction_with(
        &helper,
        snapshot.clone(),
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Update,
        "test-engine",
        true,
        |builder| builder,
    )?;

    // Each call re-derives scan files from the same snapshot and updates exactly one file, so
    // matched_dv_files is 1 per call and the accumulator must reach 2.
    let all_descriptors = sequential_dv_descriptors(&file_paths);
    for path in &file_paths {
        let mut scan_files = get_scan_files(snapshot.clone(), engine.as_ref())?;
        let dv_map = std::iter::once((path.clone(), all_descriptors[path].clone())).collect();
        helper.update_deletion_vectors(&mut txn, dv_map, scan_files.drain(..).map(Ok), &state)?;
    }
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let success = reporter.take_success();
    assert_eq!(success.num_dv_updates, 2);
    Ok(())
}
