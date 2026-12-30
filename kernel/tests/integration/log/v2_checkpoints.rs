use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::actions::{MAX_VALUES, MIN_VALUES, NUM_RECORDS};
use delta_kernel::arrow::array::{
    Array, ArrayRef, AsArray, Int32Array, Int64Array, RecordBatch, RecordBatchReader, StringArray,
    StructArray,
};
use delta_kernel::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
};
#[cfg(feature = "internal-api")]
use delta_kernel::checkpoint::LegacyCheckpointSpec;
use delta_kernel::checkpoint::{CheckpointSpec, V2CheckpointNaming, V2CheckpointOptions};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryFromKernel;
use delta_kernel::expressions::Scalar;
use delta_kernel::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use delta_kernel::schema::{StructType, schema, schema_ref};
use delta_kernel::transaction::CommitResult;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::{Engine, KernelError, Snapshot};
use itertools::Itertools;
use rstest::rstest;
use test_utils::delta_kernel_default_engine::executor::TaskExecutor;
use test_utils::rstest_reuse::apply;
use test_utils::{
    TransactionTestHelper, add_file_metadata, begin_transaction_with,
    create_table_and_load_snapshot, insert_data, insert_data_and_load, load_test_data,
    read_add_infos, read_scan, test_all_txn_modes, test_table_setup_mt, write_batch_to_table,
};

use crate::common::read_utils::read_parquet_file;
use crate::common::write_utils::{
    get_scan_files, get_simple_schema, load_existing_single_file_checkpoint_path,
    resolve_struct_field, simple_id_batch,
};

fn read_v2_checkpoint_table(test_name: impl AsRef<str>) -> delta_kernel::Result<Vec<RecordBatch>> {
    let test_dir = load_test_data("tests/data", test_name.as_ref()).unwrap();
    let test_path = test_dir.path().join(test_name.as_ref());

    let url =
        delta_kernel::try_parse_uri(test_path.to_str().expect("table path to string")).unwrap();
    let engine = test_utils::create_default_engine(&url)?;
    let snapshot = Snapshot::builder_for(url).build(engine.as_ref()).unwrap();
    let scan = snapshot.scan_builder().build()?;
    let batches = read_scan(&scan, engine)?;

    Ok(batches)
}

fn test_v2_checkpoint_with_table(
    table_name: &str,
    mut expected_table: Vec<String>,
) -> delta_kernel::Result<()> {
    let batches = read_v2_checkpoint_table(table_name)?;

    sort_lines!(expected_table);
    assert_batches_sorted_eq!(expected_table, &batches);
    Ok(())
}

/// Helper function to convert string slice vectors to String vectors
fn to_string_vec(string_slice_vec: Vec<&str>) -> Vec<String> {
    string_slice_vec
        .into_iter()
        .map(|s| s.to_string())
        .collect()
}

fn generate_sidecar_expected_data() -> Vec<String> {
    let header = vec![
        "+-----+".to_string(),
        "| id  |".to_string(),
        "+-----+".to_string(),
    ];

    // Generate rows for different ranges
    let generate_rows = |count: usize| -> Vec<String> {
        (0..count)
            .map(|id| format!("| {:<max_width$} |", id, max_width = 3))
            .collect()
    };

    [
        header,
        vec!["| 0   |".to_string(); 3],
        generate_rows(30),
        generate_rows(100),
        generate_rows(100),
        generate_rows(1000),
        vec!["+-----+".to_string()],
    ]
    .into_iter()
    .flatten()
    .collect_vec()
}

// Rustfmt is disabled to maintain the readability of the expected table
#[rustfmt::skip]
fn get_simple_id_table() -> Vec<String> {
    to_string_vec(vec![
        "+----+",
        "| id |",
        "+----+",
        "| 0  |",
        "| 1  |",
        "| 2  |",
        "| 3  |",
        "| 4  |",
        "| 5  |",
        "| 6  |",
        "| 7  |",
        "| 8  |",
        "| 9  |",
        "+----+",
    ])
}

// Rustfmt is disabled to maintain the readability of the expected table
#[rustfmt::skip]
fn get_classic_checkpoint_table() -> Vec<String> {
    to_string_vec(vec![
        "+----+",
        "| id |",
        "+----+",
        "| 0  |",
        "| 1  |",
        "| 2  |",
        "| 3  |",
        "| 4  |",
        "| 5  |",
        "| 6  |",
        "| 7  |",
        "| 8  |",
        "| 9  |",
        "| 10 |",
        "| 11 |",
        "| 12 |",
        "| 13 |",
        "| 14 |",
        "| 15 |",
        "| 16 |",
        "| 17 |",
        "| 18 |",
        "| 19 |",
        "+----+",
    ])
}

// Rustfmt is disabled to maintain the readability of the expected table
#[rustfmt::skip]
fn get_without_sidecars_table() -> Vec<String> {
    to_string_vec(vec![
        "+------+",
        "| id   |",
        "+------+",
        "| 0    |",
        "| 1    |",
        "| 2    |",
        "| 3    |",
        "| 4    |",
        "| 5    |",
        "| 6    |",
        "| 7    |",
        "| 8    |",
        "| 9    |",
        "| 2718 |",
        "+------+",
    ])
}

/// The test cases below are derived from delta-spark's `CheckpointSuite`.
///
/// These tests are converted from delta-spark using the following process:
/// 1. Specific test cases of interest in `delta-spark` were modified to persist their generated
///    tables
/// 2. These tables were compressed into `.tar.zst` archives and copied to delta-kernel-rs
/// 3. Each test loads a stored table, scans it, and asserts that the returned table state matches
///    the expected state derived from the corresponding table insertions in `delta-spark`
///
/// The following is the ported list of `delta-spark` tests -> `delta-kernel-rs` tests:
///
/// - `multipart v2 checkpoint` -> `v2_checkpoints_json_with_sidecars`
/// - `multipart v2 checkpoint` -> `v2_checkpoints_parquet_with_sidecars`
/// - `All actions in V2 manifest` -> `v2_checkpoints_json_without_sidecars`
/// - `All actions in V2 manifest` -> `v2_checkpoints_parquet_without_sidecars`
/// - `V2 Checkpoint compat file equivalency to normal V2 Checkpoint` ->
///   `v2_classic_checkpoint_json`
/// - `V2 Checkpoint compat file equivalency to normal V2 Checkpoint` ->
///   `v2_classic_checkpoint_parquet`
/// - `last checkpoint contains correct schema for v1/v2 Checkpoints` ->
///   `v2_checkpoints_json_with_last_checkpoint`
/// - `last checkpoint contains correct schema for v1/v2 Checkpoints` ->
///   `v2_checkpoints_parquet_with_last_checkpoint`
#[test]
fn v2_checkpoints_json_with_sidecars() -> delta_kernel::Result<()> {
    test_v2_checkpoint_with_table(
        "v2-checkpoints-json-with-sidecars",
        generate_sidecar_expected_data(),
    )
}

#[test]
fn v2_checkpoints_parquet_with_sidecars() -> delta_kernel::Result<()> {
    test_v2_checkpoint_with_table(
        "v2-checkpoints-parquet-with-sidecars",
        generate_sidecar_expected_data(),
    )
}

#[test]
fn v2_checkpoints_json_without_sidecars() -> delta_kernel::Result<()> {
    test_v2_checkpoint_with_table(
        "v2-checkpoints-json-without-sidecars",
        get_without_sidecars_table(),
    )
}

#[test]
fn v2_checkpoints_parquet_without_sidecars() -> delta_kernel::Result<()> {
    test_v2_checkpoint_with_table(
        "v2-checkpoints-parquet-without-sidecars",
        get_without_sidecars_table(),
    )
}

#[test]
fn v2_classic_checkpoint_json() -> delta_kernel::Result<()> {
    test_v2_checkpoint_with_table("v2-classic-checkpoint-json", get_classic_checkpoint_table())
}

#[test]
fn v2_classic_checkpoint_parquet() -> delta_kernel::Result<()> {
    test_v2_checkpoint_with_table(
        "v2-classic-checkpoint-parquet",
        get_classic_checkpoint_table(),
    )
}

#[test]
fn v2_checkpoints_json_with_last_checkpoint() -> delta_kernel::Result<()> {
    test_v2_checkpoint_with_table(
        "v2-checkpoints-json-with-last-checkpoint",
        get_simple_id_table(),
    )
}

#[test]
fn v2_checkpoints_parquet_with_last_checkpoint() -> delta_kernel::Result<()> {
    test_v2_checkpoint_with_table(
        "v2-checkpoints-parquet-with-last-checkpoint",
        get_simple_id_table(),
    )
}

/// Tests that writing a V2 checkpoint to parquet succeeds.
///
/// V2 checkpoints include a checkpointMetadata batch in addition to the regular action
/// batches. All batches in a parquet file must share the same schema. This test verifies
/// that `snapshot.checkpoint()` can write a V2 checkpoint without schema mismatch errors.
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_checkpoint_parquet_write(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    let schema = schema_ref! { nullable "value": INTEGER };
    let txn = helper.build_txn(
        create_table(&table_path, schema.clone(), "Test/1.0", true)
            .with_table_properties([("delta.checkpointPolicy", "v2")]),
        engine.as_ref(),
    )?;
    let _ = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;

    // Commit an add action via the transaction API so the checkpoint has action batches
    let snapshot0 = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let (result, _) = insert_data(
        &helper,
        snapshot0,
        &engine,
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .await?;

    let CommitResult::Committed(committed) = result else {
        panic!("Expected Committed");
    };

    let snapshot = committed
        .post_commit_snapshot()
        .expect("expected post-commit snapshot");

    // This writes to parquet — will fail if the checkpointMetadata batch has a different
    // schema than the action batches.
    snapshot.checkpoint(engine.as_ref(), &CheckpointSpec::default())?;

    let ckpt_file = load_existing_single_file_checkpoint_path(&table_path, snapshot.version());
    let ckpt_batch = read_parquet_file(&ckpt_file);
    let metadata = get_struct_column_from_record_batch(&ckpt_batch, "checkpointMetadata");
    let rows = valid_row_indices(metadata, ckpt_batch.num_rows());
    assert_eq!(rows.len(), 1);
    assert!(metadata.column_by_name("tags").unwrap().is_null(rows[0]));
    // Protocol, table metadata, one inline Add and one checkpointMetadata action.
    assert_eq!(ckpt_batch.num_rows(), 4);
    assert_eq!(
        read_last_checkpoint(&table_path)["size"],
        ckpt_batch.num_rows()
    );

    // Verify the checkpoint was written and is used by a fresh snapshot
    let snapshot2 = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(snapshot2.version(), 1);
    let log_segment = snapshot2.log_segment();
    assert!(
        !log_segment.listed.checkpoint_parts.is_empty(),
        "expected snapshot to use the written checkpoint, but checkpoint_parts is empty"
    );
    assert_eq!(
        log_segment.checkpoint_version,
        Some(1),
        "expected checkpoint at version 1"
    );
    assert!(
        log_segment.listed.ascending_commit_files.is_empty(),
        "expected no commit files after checkpoint, but found: {:?}",
        log_segment.listed.ascending_commit_files
    );

    // Verify reading data from the checkpointed snapshot returns the expected rows
    let scan = snapshot2.scan_builder().build()?;
    let batches = read_scan(&scan, engine.clone() as Arc<dyn delta_kernel::Engine>)?;
    assert_batches_sorted_eq!(
        vec![
            "+-------+",
            "| value |",
            "+-------+",
            "| 1     |",
            "+-------+",
        ],
        &batches
    );

    Ok(())
}

/// E2E test for V2 sidecar checkpoint write and read. Builds a V2 table with mixed types of
/// delta actions, writes a sidecar checkpoint, then adds more commits on top. Verifies
/// `_last_checkpoint`, the checkpoint parquet contents, and performs a scan to verify the data
/// is correct.
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_checkpoint_with_sidecars(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    // === Step 1: Create V2 table with adds, removes, domain metadata, and set-transactions ===
    let snapshot =
        v2_table_with_domain_metadata_and_txn(&helper, &table_path, &table_url, &engine).await?;
    let version = snapshot.version() as i64;

    // === Step 2: Write V2 checkpoint with sidecars (hint=2 splits actions across sidecars) ===
    let checkpoint_spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(
        std::num::NonZeroUsize::new(2),
    ));
    snapshot.checkpoint(engine.as_ref(), &checkpoint_spec)?;

    // === Step 3: Add post-checkpoint commits (insert + domain metadata update) ===
    let info_field = Arc::new(ArrowField::new("name", ArrowDataType::Utf8, true));
    let info_array: ArrayRef = Arc::new(StructArray::from(vec![(
        info_field,
        Arc::new(StringArray::from(vec![Some("quinn")])) as ArrayRef,
    )]));
    let post_ckpt_snapshot = insert_data_and_load(
        &helper,
        Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?,
        &engine,
        vec![Arc::new(Int32Array::from(vec![17])) as ArrayRef, info_array],
    )
    .await?;

    let txn = begin_transaction_with(
        &helper,
        post_ckpt_snapshot,
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder.with_domain_metadata("app.settings", r#"{"version":3}"#),
    )?;
    let post_ckpt_snapshot = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    // === Step 4: Validate `_last_checkpoint` (version, size, sizeInBytes, numOfAddFiles) ===
    let last_ckpt = read_last_checkpoint(&table_path);
    let ckpt_file = load_existing_single_file_checkpoint_path(&table_path, version as _);
    let ckpt_file_size = std::fs::metadata(&ckpt_file).unwrap().len() as i64;
    let sidecars_dir_for_size = std::path::Path::new(&table_path).join("_delta_log/_sidecars");
    let sidecars_total_size: i64 = list_sidecar_parquet_files(&sidecars_dir_for_size)
        .iter()
        .map(|e| e.metadata().unwrap().len() as i64)
        .sum();

    assert_eq!(last_ckpt["version"], version);
    // size = 1 protocol + 1 metadata + 8 adds + 8 removes + 3 domain metadata
    //       + 2 set-transactions (app1 reconciled to the latest) + 1 checkpointMetadata
    //       + 5 sidecar references = 29
    assert_eq!(last_ckpt["size"].as_i64().unwrap(), 29);
    assert_eq!(
        last_ckpt["sizeInBytes"].as_i64().unwrap(),
        ckpt_file_size + sidecars_total_size
    );
    assert_eq!(last_ckpt["numOfAddFiles"], 8);

    // === Step 5: Read raw checkpoint parquet and validate fields ===
    //   - Main checkpoint has sidecar, protocol, metadata, checkpointMetadata, domainMetadata, txn
    //   - Main checkpoint has NO add/remove actions (they live in sidecars)
    //   - 5 sidecar references match the actual sidecar files on disk
    //   - Sidecar files contain only add/remove actions
    //   - Per-sidecar distribution: 1 sidecar with 8 removes, 4 sidecars with 2 adds each
    //   - checkpointMetadata version matches checkpoint version
    //   - 3 reconciled domain metadata actions
    //   - 2 reconciled txn actions (`app1@3`, `app2@5`)
    let ckpt_batch = read_parquet_file(&ckpt_file);
    let ckpt_schema = ckpt_batch.schema();

    // Main checkpoint must contain non-file action columns plus a `sidecar` column.
    for field_name in [
        "protocol",
        "metaData",
        "checkpointMetadata",
        "domainMetadata",
        "sidecar",
        "txn",
    ] {
        assert!(
            ckpt_schema.field_with_name(field_name).is_ok(),
            "checkpoint should have {field_name}"
        );
    }

    // Validate sidecar actions in the main checkpoint
    let sidecar_col = get_struct_column_from_record_batch(&ckpt_batch, "sidecar");
    let sidecar_rows = valid_row_indices(sidecar_col, ckpt_batch.num_rows());
    // 1 sidecar for the bulk-remove batch (8 removes) + 4 sidecars for adds (2 each)
    assert_eq!(
        sidecar_rows.len(),
        5,
        "checkpoint should contain 5 sidecar action rows"
    );

    assert_sidecar_actions_match_disk(sidecar_col, &sidecar_rows, &table_path, engine.as_ref());

    // Main checkpoint must NOT contain add/remove actions (they live in sidecars)
    for action in ["add", "remove"] {
        let col = get_struct_column_from_record_batch(&ckpt_batch, action);
        let rows = valid_row_indices(col, ckpt_batch.num_rows());
        assert!(
            rows.is_empty(),
            "main checkpoint should not contain {action} actions when sidecars are used, \
             but found {} rows",
            rows.len()
        );
    }

    // Validate sidecar files contain ONLY add/remove file actions
    let sidecars_dir = std::path::Path::new(&table_path).join("_delta_log/_sidecars");
    let per_sidecar = assert_sidecars_contain_only_file_actions(&sidecars_dir);
    // 1 sidecar has 8 removes (bulk delete can't be split), 4 sidecars have 2 adds each
    assert_eq!(
        per_sidecar,
        vec![(0, 8), (2, 0), (2, 0), (2, 0), (2, 0)],
        "per-sidecar (adds, removes) distribution"
    );

    // Validate checkpointMetadata action
    let ckpt_meta_col = get_struct_column_from_record_batch(&ckpt_batch, "checkpointMetadata");
    let ckpt_meta_rows = valid_row_indices(ckpt_meta_col, ckpt_batch.num_rows());
    assert_eq!(
        ckpt_meta_rows.len(),
        1,
        "should have exactly one checkpointMetadata action"
    );
    let version_col = ckpt_meta_col
        .column_by_name("version")
        .expect("checkpointMetadata should have version field");
    assert_eq!(
        version_col
            .as_primitive::<delta_kernel::arrow::datatypes::Int64Type>()
            .value(ckpt_meta_rows[0]),
        version,
        "checkpointMetadata version should match checkpoint version"
    );

    let tags = checkpoint_tags(ckpt_meta_col, ckpt_meta_rows[0]);
    assert_eq!(tags.len(), 4);
    assert_eq!(tags["numOfAddFiles"], "8");
    assert_eq!(tags["sidecarNumActions"], "16");
    assert_eq!(tags["sidecarSizeInBytes"], sidecars_total_size.to_string());
    let schema: StructType = serde_json::from_str(&tags["sidecarFileSchema"]).unwrap();
    let expected = ArrowSchema::try_from_kernel(&schema).unwrap();
    for entry in list_sidecar_parquet_files(&sidecars_dir) {
        let actual = read_parquet_file(&entry.path()).schema();
        assert_eq!(actual.fields(), expected.fields());
    }

    // Validate domainMetadata actions: exactly 3 (app.settings, app.feature_flags, app.analytics)
    let dm_col = get_struct_column_from_record_batch(&ckpt_batch, "domainMetadata");
    let dm_rows = valid_row_indices(dm_col, ckpt_batch.num_rows());
    assert_eq!(
        dm_rows.len(),
        3,
        "checkpoint should contain exactly 3 domainMetadata actions"
    );

    // Validate txn actions: exactly 2 after reconciliation (app1@3 and app2@5).
    let txn_col = get_struct_column_from_record_batch(&ckpt_batch, "txn");
    let txn_rows = valid_row_indices(txn_col, ckpt_batch.num_rows());
    assert_eq!(
        txn_rows.len(),
        2,
        "checkpoint should contain exactly 2 txn actions after reconciliation"
    );
    let txn_app_id_col = txn_col
        .column_by_name("appId")
        .expect("txn should have appId field")
        .as_string::<i32>();
    let txn_version_col = txn_col
        .column_by_name("version")
        .expect("txn should have version field")
        .as_primitive::<delta_kernel::arrow::datatypes::Int64Type>();
    let mut txn_pairs: Vec<(String, i64)> = txn_rows
        .iter()
        .map(|&r| {
            (
                txn_app_id_col.value(r).to_string(),
                txn_version_col.value(r),
            )
        })
        .collect();
    txn_pairs.sort();
    assert_eq!(
        txn_pairs,
        vec![("app1".to_string(), 3), ("app2".to_string(), 5)],
        "txn actions should reflect reconciliation (app1 kept at latest version)"
    );

    // === Step 6: Load fresh snapshot from checkpoint + post-checkpoint commits ===
    let fresh_snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    assert_eq!(fresh_snapshot.version(), post_ckpt_snapshot.version());
    // Assert that we are reading from the checkpoint + post-checkpoint commits
    let log_segment = fresh_snapshot.log_segment();
    assert!(
        !log_segment.listed.checkpoint_parts.is_empty(),
        "fresh snapshot should load from checkpoint"
    );
    assert_eq!(log_segment.checkpoint_version, Some(version as u64));
    assert_eq!(
        log_segment.listed.ascending_commit_files.len(),
        2,
        "expected 2 commit files after checkpoint (insert + domain metadata update)"
    );

    // === Step 7: Verify domain metadata (including post-checkpoint update) ===
    assert_eq!(
        fresh_snapshot
            .reader()
            .get_domain_metadata("app.settings", engine.as_ref())?,
        Some(r#"{"version":3}"#.to_string()),
        "app.settings domain metadata should reflect the post-checkpoint update"
    );
    assert_eq!(
        fresh_snapshot
            .reader()
            .get_domain_metadata("app.feature_flags", engine.as_ref())?,
        Some(r#"{"dark_mode":true}"#.to_string()),
        "app.feature_flags domain metadata should be preserved across checkpoint"
    );
    assert_eq!(
        fresh_snapshot
            .reader()
            .get_domain_metadata("app.analytics", engine.as_ref())?,
        Some(r#"{"tracking":false}"#.to_string()),
        "app.analytics domain metadata should be preserved across checkpoint"
    );

    // === Step 8: Scan and verify data correctness ===
    let scan = fresh_snapshot.scan_builder().build()?;
    let batches = read_scan(&scan, engine.clone() as Arc<dyn delta_kernel::Engine>)?;
    // Note: The data is sorted in lexicographical order. So id 9 appears at last.
    assert_batches_sorted_eq!(
        vec![
            "+----+---------------+",
            "| id | info          |",
            "+----+---------------+",
            "| 10 | {name: judy}  |",
            "| 11 | {name: karl}  |",
            "| 12 | {name: lena}  |",
            "| 13 | {name: mike}  |",
            "| 14 | {name: nina}  |",
            "| 15 | {name: omar}  |",
            "| 16 | {name: pat}   |",
            "| 17 | {name: quinn} |",
            "| 9  | {name: ivan}  |",
            "+----+---------------+",
        ],
        &batches
    );

    Ok(())
}

/// E2E test: create a partitioned table with stats, write several commits, checkpoint,
/// then read the raw checkpoint parquet to verify `stats_parsed`, `stats`, and
/// `partitionValues_parsed` fields are correctly populated.
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_checkpoint_partition_values_parsed_and_stats(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    let snapshot2 =
        create_partitioned_stats_table(&helper, &table_path, &table_url, &engine).await?;

    // Write V2 checkpoint with sidecars at version 2
    let checkpoint_spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(
        std::num::NonZeroUsize::new(1),
    ));
    snapshot2.checkpoint(engine.as_ref(), &checkpoint_spec)?;

    // === Validate sidecar structure ===
    let sidecars_dir = std::path::Path::new(&table_path).join("_delta_log/_sidecars");
    let per_sidecar = assert_sidecars_contain_only_file_actions(&sidecars_dir);
    // 2 adds with hint=1 -> 2 sidecars with 1 add each
    assert_eq!(
        per_sidecar,
        vec![(1, 0), (1, 0)],
        "per-sidecar (adds, removes) distribution"
    );

    // Unequal Add and Remove counts catch swapped arguments in the metadata writer.
    let root_path = load_existing_single_file_checkpoint_path(&table_path, snapshot2.version());
    let root = read_parquet_file(&root_path);
    let metadata = get_struct_column_from_record_batch(&root, "checkpointMetadata");
    let rows = valid_row_indices(metadata, root.num_rows());
    assert_eq!(rows.len(), 1);
    let tags = checkpoint_tags(metadata, rows[0]);
    assert_eq!(tags.len(), 4);
    assert_eq!(tags["numOfAddFiles"], "2");
    assert_eq!(tags["sidecarNumActions"], "2");
    let tagged_schema: StructType = serde_json::from_str(&tags["sidecarFileSchema"]).unwrap();
    let expected_schema = ArrowSchema::try_from_kernel(&tagged_schema).unwrap();

    // === Read sidecar files and validate stats_parsed, stats JSON, and partitionValues_parsed ===
    let sidecar_files = list_sidecar_parquet_files(&sidecars_dir);

    let mut all_record_counts = Vec::new();
    let mut all_part_values = Vec::new();
    let mut all_min_ids = Vec::new();
    let mut all_max_ids = Vec::new();
    let mut all_stats_json = Vec::new();

    for sidecar_entry in &sidecar_files {
        let sidecar_batch = read_parquet_file(&sidecar_entry.path());
        assert_eq!(sidecar_batch.schema().fields(), expected_schema.fields());
        let add_col = get_struct_column_from_record_batch(&sidecar_batch, "add");
        let add_rows = valid_row_indices(add_col, sidecar_batch.num_rows());
        if add_rows.is_empty() {
            continue;
        }

        // `add.stats` is a raw JSON string.
        let stats_col = add_col
            .column_by_name("stats")
            .expect("add should have stats");
        for &row in &add_rows {
            assert!(stats_col.is_valid(row), "add.stats should be non-null");
            all_stats_json.push(stats_col.as_string::<i32>().value(row).to_string());
        }

        let stats_parsed = get_struct_column_from_struct_array(add_col, "stats_parsed");

        let num_records_col = stats_parsed
            .column_by_name(NUM_RECORDS)
            .expect("stats_parsed should have numRecords");
        for &row in &add_rows {
            all_record_counts.push(
                num_records_col
                    .as_primitive::<delta_kernel::arrow::datatypes::Int64Type>()
                    .value(row),
            );
        }

        let min_values = get_struct_column_from_struct_array(stats_parsed, MIN_VALUES);
        let min_id_col = min_values
            .column_by_name("id")
            .expect("minValues should have id");
        for &row in &add_rows {
            all_min_ids.push(
                min_id_col
                    .as_primitive::<delta_kernel::arrow::datatypes::Int64Type>()
                    .value(row),
            );
        }

        let max_values = get_struct_column_from_struct_array(stats_parsed, MAX_VALUES);
        let max_id_col = max_values
            .column_by_name("id")
            .expect("maxValues should have id");
        for &row in &add_rows {
            all_max_ids.push(
                max_id_col
                    .as_primitive::<delta_kernel::arrow::datatypes::Int64Type>()
                    .value(row),
            );
        }

        let pv_parsed = get_struct_column_from_struct_array(add_col, "partitionValues_parsed");
        let part_key_col = pv_parsed
            .column_by_name("part_key")
            .expect("partitionValues_parsed should have part_key field");
        for &row in &add_rows {
            all_part_values.push(part_key_col.as_string::<i32>().value(row).to_string());
        }
    }

    all_record_counts.sort();
    assert_eq!(
        all_record_counts,
        vec![2, 3],
        "stats_parsed.numRecords should be [2, 3] (one per partition)"
    );

    all_min_ids.sort();
    assert_eq!(
        all_min_ids,
        vec![1, 3],
        "stats_parsed.minValues.id should be [1, 3] (min id per partition)"
    );

    all_max_ids.sort();
    assert_eq!(
        all_max_ids,
        vec![2, 5],
        "stats_parsed.maxValues.id should be [2, 5] (max id per partition)"
    );

    all_part_values.sort();
    assert_eq!(
        all_part_values,
        vec!["a", "b"],
        "partitionValues_parsed.part_key should be ['a', 'b']"
    );

    // Validate stats JSON.
    let mut parsed_stats: Vec<serde_json::Value> = all_stats_json
        .iter()
        .map(|s| serde_json::from_str(s).expect("add.stats should be valid JSON"))
        .collect();
    parsed_stats.sort_by_key(|v| v[NUM_RECORDS].as_i64().unwrap());
    assert_eq!(
        parsed_stats,
        vec![
            serde_json::json!({
                "numRecords": 2,
                "minValues": { "id": 1, "name": "alice" },
                "maxValues": { "id": 2, "name": "bob" },
                "nullCount": { "id": 0, "name": 0 },
                "tightBounds": true,
            }),
            serde_json::json!({
                "numRecords": 3,
                "minValues": { "id": 3, "name": "charlie" },
                "maxValues": { "id": 5, "name": "eve" },
                "nullCount": { "id": 0, "name": 0 },
                "tightBounds": true,
            }),
        ],
        "add.stats JSON should match the expected stats"
    );

    // === Verify scan reads all data correctly after sidecar checkpoint ===
    let snapshot3 = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let scan = snapshot3.scan_builder().build()?;
    let batches = read_scan(&scan, engine.clone() as Arc<dyn delta_kernel::Engine>)?;
    assert_batches_sorted_eq!(
        vec![
            "+----+---------+----------+",
            "| id | name    | part_key |",
            "+----+---------+----------+",
            "| 1  | alice   | a        |",
            "| 2  | bob     | a        |",
            "| 3  | charlie | b        |",
            "| 4  | dave    | b        |",
            "| 5  | eve     | b        |",
            "+----+---------+----------+",
        ],
        &batches
    );

    Ok(())
}

#[cfg(feature = "internal-api")]
#[apply(test_all_txn_modes)]
#[case::v2_spec_requires_v2checkpoint_feature(
    false,
    LegacyCheckpointSpec::V2NoSidecar,
    "v2Checkpoint"
)]
#[case::v1_rejected_on_v2_table(true, LegacyCheckpointSpec::V1, "V1")]
#[case::sidecar_hint_zero_rejected(
    true,
    LegacyCheckpointSpec::V2WithSidecar {
        file_actions_per_sidecar_hint: Some(0),
    },
    "greater than 0"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_checkpoint_spec_rejected(
    helper: impl TransactionTestHelper,
    #[case] enable_v2checkpoint: bool,
    #[case] spec: LegacyCheckpointSpec,
    #[case] err_substring: &str,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    let schema = schema_ref! { nullable "value": INTEGER };

    let mut builder = create_table(&table_path, schema, "Test/1.0", true);
    if enable_v2checkpoint {
        builder = builder.with_table_properties([("delta.feature.v2Checkpoint", "supported")]);
    }
    let txn = helper.build_txn(builder, engine.as_ref())?;
    let _ = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;

    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    let result = snapshot.checkpoint_for_ffi(engine.as_ref(), Some(&spec));
    let err_msg = result.expect_err("spec should be rejected").to_string();
    assert!(
        err_msg.contains(err_substring),
        "error should mention {err_substring:?}, got: {err_msg}"
    );

    Ok(())
}

/// V2 checkpoint with sidecar on a table that has no file actions: the loop writes zero
/// sidecar files, the main checkpoint contains no `sidecar` action rows, and `_last_checkpoint`
/// reports `numOfAddFiles = 0` and `sizeInBytes` equal to the main checkpoint file size.
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_sidecar_checkpoint_with_no_file_actions(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    let schema = schema_ref! { nullable "value": INTEGER };

    // v2 table, no data commits -> only protocol + metadata at version 0.
    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true)
            .with_table_properties([("delta.checkpointPolicy", "v2")]),
        engine.as_ref(),
    )?;
    let _ = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;

    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let version = snapshot.version();

    let spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(
        std::num::NonZeroUsize::new(2),
    ));
    snapshot.checkpoint(engine.as_ref(), &spec)?;

    // No sidecar files on disk: when there are no file actions, our writer should not even
    // create the `_sidecars` directory.
    let sidecars_dir = std::path::Path::new(&table_path).join("_delta_log/_sidecars");
    assert!(
        !sidecars_dir.exists(),
        "_sidecars directory should not exist when there are no file actions, found: {}",
        sidecars_dir.display()
    );

    // Main checkpoint contains no `sidecar` action rows.
    let ckpt_file = load_existing_single_file_checkpoint_path(&table_path, version);
    let ckpt_batch = read_parquet_file(&ckpt_file);
    let sidecar_col = get_struct_column_from_record_batch(&ckpt_batch, "sidecar");
    let sidecar_rows = valid_row_indices(sidecar_col, ckpt_batch.num_rows());
    assert!(
        sidecar_rows.is_empty(),
        "main checkpoint should contain no sidecar action rows, found {}",
        sidecar_rows.len()
    );

    let metadata = get_struct_column_from_record_batch(&ckpt_batch, "checkpointMetadata");
    let rows = valid_row_indices(metadata, ckpt_batch.num_rows());
    assert_eq!(rows.len(), 1);
    let tags = checkpoint_tags(metadata, rows[0]);
    assert_eq!(tags.len(), 4);
    assert_eq!(tags["numOfAddFiles"], "0");
    assert_eq!(tags["sidecarNumActions"], "0");
    assert_eq!(tags["sidecarSizeInBytes"], "0");
    let schema: StructType = serde_json::from_str(&tags["sidecarFileSchema"]).unwrap();
    assert_eq!(schema.field_names().collect_vec(), ["add", "remove"]);

    // `_last_checkpoint` reflects zero adds and a single-file size.
    let last_ckpt = read_last_checkpoint(&table_path);
    assert_eq!(last_ckpt["numOfAddFiles"], 0);
    assert_eq!(last_ckpt["size"], ckpt_batch.num_rows());
    let ckpt_file_size = std::fs::metadata(&ckpt_file).unwrap().len() as i64;
    assert_eq!(
        last_ckpt["sizeInBytes"].as_i64().unwrap(),
        ckpt_file_size,
        "sizeInBytes should equal main checkpoint size when there are no sidecars"
    );

    Ok(())
}

fn checkpoint_tags(metadata: &StructArray, row: usize) -> HashMap<String, String> {
    let entries = metadata.column_by_name("tags").unwrap().as_map().value(row);
    let keys = entries.column(0).as_string::<i32>();
    let values = entries.column(1).as_string::<i32>();
    (0..entries.len())
        .map(|i| (keys.value(i).to_owned(), values.value(i).to_owned()))
        .collect()
}

/// Reads the `_last_checkpoint` JSON file from the table's `_delta_log` directory.
fn read_last_checkpoint(table_path: &str) -> serde_json::Value {
    let path = std::path::Path::new(table_path).join("_delta_log/_last_checkpoint");
    let content = std::fs::read_to_string(&path).expect("failed to read _last_checkpoint");
    serde_json::from_str(&content).expect("failed to parse _last_checkpoint JSON")
}

/// Creates a v2Checkpoint + domainMetadata table with a nested schema (`id: int`,
/// `info: struct { name: string }`). Inserts 8 files across several commits, removes all of
/// them, adds domain metadata (with a update for same domain), commits `txn` set-transactions
/// (with a reconciliation case for `app1`), then inserts 8 fresh files. Returns the final
/// snapshot. The table should have 8 live adds, 8 remove tombstones, 3 domain metadata
/// entries, and 2 reconciled `txn` actions (`app1@3`, `app2@5`).
///
/// Exercises every action in the V2 checkpoint schema except `sidecar`/`checkpointMetadata`,
/// which are produced by the checkpoint writer itself.
async fn v2_table_with_domain_metadata_and_txn<E: TaskExecutor>(
    helper: &impl TransactionTestHelper,
    table_path: &str,
    table_url: &url::Url,
    engine: &Arc<test_utils::delta_kernel_default_engine::DefaultEngine<E>>,
) -> delta_kernel::Result<Arc<Snapshot>> {
    let state = helper.new_state(None);
    fn make_info_array(names: &[&str]) -> ArrayRef {
        let name_array: ArrayRef = Arc::new(StringArray::from(
            names.iter().map(|s| Some(*s)).collect::<Vec<_>>(),
        ));
        let field = Arc::new(ArrowField::new("name", ArrowDataType::Utf8, true));
        Arc::new(StructArray::from(vec![(field, name_array)]))
    }

    fn make_columns(id: i32, name: &str) -> Vec<ArrayRef> {
        vec![
            Arc::new(Int32Array::from(vec![id])) as ArrayRef,
            make_info_array(&[name]),
        ]
    }

    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "info": {
            nullable "name": STRING,
        },
    };

    let txn = helper.build_txn(
        create_table(table_path, schema.clone(), "Test/1.0", true).with_table_properties([
            ("delta.checkpointPolicy", "v2"),
            ("delta.feature.domainMetadata", "supported"),
        ]),
        engine.as_ref(),
    )?;
    let _ = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;

    // Insert 8 files (one per commit) -> ids 1..=8
    let mut snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let names = [
        "alice", "bob", "carol", "dave", "eve", "frank", "grace", "heidi",
    ];
    for (i, name) in names.iter().enumerate() {
        snapshot = insert_data_and_load(helper, snapshot, engine, make_columns(i as i32 + 1, name))
            .await?;
    }

    // Domain metadata commit (no data) -- exercises the empty-file-batch skip path in the
    // sidecar splitter. Sets two domains initially.
    let txn = begin_transaction_with(
        helper,
        snapshot,
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| {
            builder
                .with_domain_metadata("app.settings", r#"{"version":1}"#)
                .with_domain_metadata("app.feature_flags", r#"{"dark_mode":true}"#)
        },
    )?;
    snapshot = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    // Another domain metadata commit -- updates "app.settings" to verify reconciliation
    // picks the latest value, and adds a new domain.
    let txn = begin_transaction_with(
        helper,
        snapshot,
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| {
            builder
                .with_domain_metadata("app.analytics", r#"{"tracking":false}"#)
                .with_domain_metadata("app.settings", r#"{"version":2}"#)
        },
    )?;
    snapshot = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    // SetTransaction commits -- exercise `txn` actions in checkpoint. Two distinct app_ids
    // plus a second update to `app1` to verify reconciliation picks the latest version.
    for (app_id, version) in [("app1", 1i64), ("app2", 5), ("app1", 3)] {
        let txn = begin_transaction_with(
            helper,
            snapshot,
            engine.as_ref(),
            delta_kernel::transaction::UpdateTableOperation::Write,
            "test-engine",
            true,
            |builder| builder.with_transaction_id(app_id, version),
        )?;
        snapshot = helper
            .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
            .unwrap_post_commit_snapshot();
    }

    // Remove all 8 files -> 8 remove tombstones
    let scan = snapshot.clone().scan_builder().build()?;
    let mut txn = begin_transaction_with(
        helper,
        snapshot,
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Delete,
        "test-engine",
        true,
        |builder| builder,
    )?;
    for sm in scan.scan_metadata(engine.as_ref())? {
        helper.stage_file_removals(&mut txn, sm?.scan_files, &state)?;
    }
    snapshot = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    // Insert 8 fresh files (one per commit) -> ids 9..=16
    let names = [
        "ivan", "judy", "karl", "lena", "mike", "nina", "omar", "pat",
    ];
    for (i, name) in names.iter().enumerate() {
        snapshot = insert_data_and_load(helper, snapshot, engine, make_columns(i as i32 + 9, name))
            .await?;
    }

    Ok(snapshot)
}

/// Extracts a named struct column from a `RecordBatch`, panicking if missing or wrong type.
fn get_struct_column_from_record_batch<'a>(batch: &'a RecordBatch, name: &str) -> &'a StructArray {
    batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("batch should have column '{name}'"))
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap_or_else(|| panic!("column '{name}' should be a StructArray"))
}

/// Returns indices of non-null (valid) rows for a column in a batch.
fn valid_row_indices(col: &dyn Array, num_rows: usize) -> Vec<usize> {
    (0..num_rows).filter(|&i| col.is_valid(i)).collect()
}

/// Extracts a named struct sub-column from a `StructArray`, panicking if missing or wrong type.
fn get_struct_column_from_struct_array<'a>(parent: &'a StructArray, name: &str) -> &'a StructArray {
    parent
        .column_by_name(name)
        .unwrap_or_else(|| panic!("struct should have field '{name}'"))
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap_or_else(|| panic!("field '{name}' should be a StructArray"))
}

/// Lists all sidecar parquet files in the `_sidecars` directory.
fn list_sidecar_parquet_files(sidecars_dir: &std::path::Path) -> Vec<std::fs::DirEntry> {
    std::fs::read_dir(sidecars_dir)
        .expect("failed to list sidecars dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".parquet"))
        .collect()
}

/// Validates that sidecar action rows in the main checkpoint have correct path, sizeInBytes,
/// and modificationTime matching actual files on disk.
fn assert_sidecar_actions_match_disk(
    sidecar_col: &StructArray,
    sidecar_rows: &[usize],
    table_path: &str,
    engine: &dyn Engine,
) {
    let sidecar_path_col = sidecar_col
        .column_by_name("path")
        .expect("sidecar should have path field");
    let sidecar_size_col = sidecar_col
        .column_by_name("sizeInBytes")
        .expect("sidecar should have sizeInBytes field");
    let sidecar_mtime_col = sidecar_col
        .column_by_name("modificationTime")
        .expect("sidecar should have modificationTime field");
    let sidecar_tags_col = sidecar_col
        .column_by_name("tags")
        .expect("sidecar should have tags field");
    let sidecars_base = delta_kernel::try_parse_uri(table_path)
        .unwrap()
        .join("_delta_log/_sidecars/")
        .unwrap();

    for &row in sidecar_rows {
        let path = sidecar_path_col.as_string::<i32>().value(row);
        assert!(
            path.ends_with(".parquet"),
            "sidecar path should be a parquet file, got: {path}"
        );

        let sidecar_url = sidecars_base.join(path).unwrap();
        let file_meta = engine
            .storage_handler()
            .head(&sidecar_url)
            .unwrap_or_else(|e| panic!("sidecar file {path} should exist: {e}"));

        let recorded_size = sidecar_size_col
            .as_primitive::<delta_kernel::arrow::datatypes::Int64Type>()
            .value(row);
        assert_eq!(
            recorded_size, file_meta.size as i64,
            "sidecar sizeInBytes should match actual file size for {path}"
        );

        let recorded_mtime = sidecar_mtime_col
            .as_primitive::<delta_kernel::arrow::datatypes::Int64Type>()
            .value(row);
        assert_eq!(
            recorded_mtime, file_meta.last_modified,
            "sidecar modificationTime should match actual file mtime for {path}"
        );

        assert!(
            sidecar_tags_col.is_null(row),
            "sidecar tags should be null for {path}"
        );
    }
}

/// Reads all sidecar parquet files from the `_sidecars` directory. Asserts each sidecar
/// contains only add/remove file actions (no non-file actions). Returns a sorted list of
/// `(add_count, remove_count)` per sidecar.
fn assert_sidecars_contain_only_file_actions(
    sidecars_dir: &std::path::Path,
) -> Vec<(usize, usize)> {
    let sidecar_files = list_sidecar_parquet_files(sidecars_dir);
    assert!(
        !sidecar_files.is_empty(),
        "should have at least one sidecar parquet file in _delta_log/_sidecars/"
    );

    let mut per_sidecar_counts: Vec<(usize, usize)> = Vec::new();
    for sidecar_entry in &sidecar_files {
        let sidecar_batch = read_parquet_file(&sidecar_entry.path());
        let sidecar_schema = sidecar_batch.schema();

        // Sidecar must have add and/or remove columns
        assert!(
            sidecar_schema.field_with_name("add").is_ok()
                || sidecar_schema.field_with_name("remove").is_ok(),
            "sidecar file should contain add and/or remove columns"
        );

        // Sidecar must NOT contain non-file actions
        for forbidden in &[
            "protocol",
            "metaData",
            "checkpointMetadata",
            "domainMetadata",
            "txn",
            "sidecar",
        ] {
            if let Ok(field) = sidecar_schema.field_with_name(forbidden) {
                let col = sidecar_batch.column_by_name(forbidden).unwrap();
                let non_null = valid_row_indices(col, sidecar_batch.num_rows()).len();
                assert_eq!(
                    non_null, 0,
                    "sidecar should not contain non-null {forbidden} actions, \
                     but found {non_null} (field type: {field:?})"
                );
            }
        }

        let adds = sidecar_batch
            .column_by_name("add")
            .map(|c| valid_row_indices(c, sidecar_batch.num_rows()).len())
            .unwrap_or(0);
        let removes = sidecar_batch
            .column_by_name("remove")
            .map(|c| valid_row_indices(c, sidecar_batch.num_rows()).len())
            .unwrap_or(0);
        per_sidecar_counts.push((adds, removes));
    }
    per_sidecar_counts.sort();
    per_sidecar_counts
}

/// Creates a partitioned table with stats (`id: long`, `name: string`, partition `part_key`),
/// writes two commits (partition "a" with 2 rows, partition "b" with 3 rows), and returns
/// the snapshot after both commits.
async fn create_partitioned_stats_table<E: TaskExecutor>(
    helper: &impl TransactionTestHelper,
    table_path: &str,
    table_url: &url::Url,
    engine: &Arc<test_utils::delta_kernel_default_engine::DefaultEngine<E>>,
) -> delta_kernel::Result<Arc<Snapshot>> {
    let state = helper.new_state(None);
    let schema = schema_ref! {
        nullable "id": LONG,
        nullable "name": STRING,
        nullable "part_key": STRING,
    };

    let txn = helper.build_txn(
        create_table(table_path, schema.clone(), "Test/1.0", true)
            .with_table_properties([
                ("delta.checkpointPolicy", "v2"),
                ("delta.checkpoint.writeStatsAsStruct", "true"),
            ])
            .with_data_layout(DataLayout::partitioned(["part_key"])),
        engine.as_ref(),
    )?;
    let _ = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;

    let data_schema = schema! {
        nullable "id": LONG,
        nullable "name": STRING,
    };
    let arrow_schema =
        Arc::new(ArrowSchema::try_from_kernel(&data_schema).map_err(KernelError::from)?);

    let batch1 = RecordBatch::try_new(
        arrow_schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("alice"), Some("bob")])) as ArrayRef,
        ],
    )
    .unwrap();
    let snapshot0 = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let snapshot1 = write_batch_to_table(
        helper,
        &snapshot0,
        engine.as_ref(),
        batch1,
        HashMap::from([("part_key".to_string(), Scalar::from("a"))]),
    )
    .await?;

    let batch2 = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int64Array::from(vec![3, 4, 5])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                Some("charlie"),
                Some("dave"),
                Some("eve"),
            ])) as ArrayRef,
        ],
    )
    .unwrap();
    let snapshot2 = write_batch_to_table(
        helper,
        &snapshot1,
        engine.as_ref(),
        batch2,
        HashMap::from([("part_key".to_string(), Scalar::from("b"))]),
    )
    .await?;

    Ok(snapshot2)
}

#[apply(test_all_txn_modes)]
#[case::follow_v2_policy(CheckpointSpec::default(), true)]
#[case::override_with_v1(CheckpointSpec::V1, false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_checkpoint_on_v2_table(
    helper: impl TransactionTestHelper,
    #[case] spec: CheckpointSpec,
    #[case] expect_v2: bool,
) -> delta_kernel::Result<()> {
    // GIVEN: A table configured to write V2 checkpoints with a data file.
    let schema = get_simple_schema();
    let (_tmp_dir, table_path, engine) = test_table_setup_mt()?;
    let mut snapshot = create_table_and_load_snapshot(
        &helper,
        &table_path,
        schema.clone(),
        engine.as_ref(),
        &[("delta.checkpointPolicy", "v2")],
    )?;

    snapshot = write_batch_to_table(
        &helper,
        &snapshot,
        engine.as_ref(),
        simple_id_batch(&schema, vec![1, 2]),
        HashMap::new(),
    )
    .await?;

    let version = snapshot.version();
    // WHEN: The caller follows the policy or overrides this write with V1.
    snapshot.checkpoint(engine.as_ref(), &spec)?;

    // THEN: Both layouts are inline. Only V2 includes checkpointMetadata.

    let sidecars_dir = std::path::Path::new(&table_path).join("_delta_log/_sidecars");
    assert!(
        !sidecars_dir.exists(),
        "_sidecars directory should not exist for a checkpoint without sidecars, found: {}",
        sidecars_dir.display()
    );

    let ckpt_path = load_existing_single_file_checkpoint_path(&table_path, version);
    let file = std::fs::File::open(&ckpt_path).map_err(KernelError::from)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(KernelError::from)?
        .build()
        .map_err(KernelError::from)?;
    let schema = reader.schema();
    assert_eq!(
        schema.field_with_name("checkpointMetadata").is_ok(),
        expect_v2
    );
    let reloaded = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(reloaded.version(), version);
    assert_eq!(reloaded.log_segment().checkpoint_version, Some(version));
    assert_eq!(
        reloaded.table_properties().checkpoint_policy,
        Some(delta_kernel::table_properties::CheckpointPolicy::V2)
    );

    Ok(())
}

// ============================================================================
// Cross-feature V2 sidecar checkpoint tests
// ============================================================================

/// V2 sidecar checkpoint works end-to-end on a table that combines `v2Checkpoint` with
/// one other feature/layout. After the checkpoint, a fresh snapshot loads from the
/// checkpoint with no trailing commits and the scan returns the full 6-row dataset.
#[apply(test_all_txn_modes)]
#[case::clustered(vec![CrossFeature::Clustered])]
#[case::column_mapping_and_partitioned(vec![CrossFeature::ColumnMapping, CrossFeature::Partitioned])]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_sidecar_checkpoint_cross_feature(
    helper: impl TransactionTestHelper,
    #[case] features: Vec<CrossFeature>,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    let snapshot =
        build_v2_table_with_feature(&helper, &table_path, &table_url, &engine, &features).await?;
    let version = snapshot.version();

    // 3 add files with hint=2 -> 2 sidecars: one with 2 adds, one with 1 add.
    let spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(
        std::num::NonZeroUsize::new(2),
    ));
    snapshot.checkpoint(engine.as_ref(), &spec)?;

    let sidecars_dir = std::path::Path::new(&table_path).join("_delta_log/_sidecars");
    let per_sidecar = assert_sidecars_contain_only_file_actions(&sidecars_dir);
    assert_eq!(
        per_sidecar,
        vec![(1, 0), (2, 0)],
        "per-sidecar (adds, removes) distribution does not match expected"
    );

    // Fresh snapshot loads from the checkpoint with no trailing commits.
    let fresh = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(fresh.version(), version);
    let log_segment = fresh.log_segment();
    assert!(
        !log_segment.listed.checkpoint_parts.is_empty(),
        "fresh snapshot should load from the checkpoint"
    );
    assert_eq!(log_segment.checkpoint_version, Some(version));
    assert!(
        log_segment.listed.ascending_commit_files.is_empty(),
        "no commit files should remain after the checkpoint"
    );

    let scan = fresh.scan_builder().build()?;
    let batches = read_scan(&scan, engine.clone() as Arc<dyn delta_kernel::Engine>)?;
    assert_batches_sorted_eq!(
        vec![
            "+----+-------+--------+",
            "| id | value | region |",
            "+----+-------+--------+",
            "| 1  | a     | east   |",
            "| 2  | b     | east   |",
            "| 3  | c     | west   |",
            "| 4  | d     | west   |",
            "| 5  | e     | north  |",
            "| 6  | f     | north  |",
            "+----+-------+--------+",
        ],
        &batches
    );

    Ok(())
}

/// Two consecutive V2 sidecar checkpoints with writes in between. After the second
/// checkpoint, `_last_checkpoint` advances to the latest version, the fresh snapshot
/// loads from that checkpoint with no trailing commits, and the scan returns the union
/// of both write phases.
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_sidecar_consecutive_checkpoints(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    let schema = get_simple_schema();
    let snapshot = create_table_and_load_snapshot(
        &helper,
        &table_path,
        schema.clone(),
        engine.as_ref(),
        &[("delta.checkpointPolicy", "v2")],
    )?;

    let spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(
        std::num::NonZeroUsize::new(1),
    ));

    // === Phase 1: write [1, 2] and [3, 4], then checkpoint. ===
    let snapshot = write_batch_to_table(
        &helper,
        &snapshot,
        engine.as_ref(),
        simple_id_batch(&schema, vec![1, 2]),
        HashMap::new(),
    )
    .await?;
    let snapshot = write_batch_to_table(
        &helper,
        &snapshot,
        engine.as_ref(),
        simple_id_batch(&schema, vec![3, 4]),
        HashMap::new(),
    )
    .await?;
    let v_first = snapshot.version();
    snapshot.checkpoint(engine.as_ref(), &spec)?;
    assert_eq!(
        read_last_checkpoint(&table_path)["version"].as_u64(),
        Some(v_first),
        "_last_checkpoint should point to the first checkpoint"
    );

    // === Phase 2: write [5, 6] and [7, 8] from a fresh snapshot, then checkpoint again. ===
    let after_first_ckpt = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let snapshot = write_batch_to_table(
        &helper,
        &after_first_ckpt,
        engine.as_ref(),
        simple_id_batch(&schema, vec![5, 6]),
        HashMap::new(),
    )
    .await?;
    let snapshot = write_batch_to_table(
        &helper,
        &snapshot,
        engine.as_ref(),
        simple_id_batch(&schema, vec![7, 8]),
        HashMap::new(),
    )
    .await?;
    let v_second = snapshot.version();
    snapshot.checkpoint(engine.as_ref(), &spec)?;

    // === Validate _last_checkpoint advanced and reflects all 4 add files. ===
    let last = read_last_checkpoint(&table_path);
    assert_eq!(last["version"].as_u64(), Some(v_second));
    assert_eq!(last["numOfAddFiles"].as_i64(), Some(4));

    // === Fresh snapshot loads from the second checkpoint with no trailing commits. ===
    let fresh = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(fresh.version(), v_second);
    let log_segment = fresh.log_segment();
    assert_eq!(log_segment.checkpoint_version, Some(v_second));
    assert!(
        log_segment.listed.ascending_commit_files.is_empty(),
        "no commit files should remain after the second checkpoint"
    );

    // === Scan returns all 8 ids written across both phases. ===
    let scan = fresh.scan_builder().build()?;
    let batches = read_scan(&scan, engine.clone() as Arc<dyn delta_kernel::Engine>)?;
    #[rustfmt::skip]
    let expected = vec![
        "+----+",
        "| id |",
        "+----+",
        "| 1  |",
        "| 2  |",
        "| 3  |",
        "| 4  |",
        "| 5  |",
        "| 6  |",
        "| 7  |",
        "| 8  |",
        "+----+",
    ];
    assert_batches_sorted_eq!(expected, &batches);

    Ok(())
}

/// On a table with `deletionVectors` + `rowTracking` enabled, insert data, apply DV and write a
/// V2 sidecar checkpoint. Scan back and make sure the DV and row-tracking columns are present.
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_sidecar_preserves_dv_and_row_tracking_on_add(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let schema = get_simple_schema();

    // === Step 1: Create v2 + DV + row-tracking table. ===
    let txn = helper.build_txn(
        create_table(&table_path, schema.clone(), "Test/1.0", true).with_table_properties([
            ("delta.checkpointPolicy", "v2"),
            ("delta.feature.deletionVectors", "supported"),
            ("delta.enableDeletionVectors", "true"),
            ("delta.enableRowTracking", "true"),
        ]),
        engine.as_ref(),
    )?;
    let _ = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;

    // === Step 2: Append one batch. ===
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let snapshot = write_batch_to_table(
        &helper,
        &snapshot,
        engine.as_ref(),
        simple_id_batch(&schema, vec![1, 2, 3]),
        HashMap::new(),
    )
    .await?;

    // === Step 3: Apply a DV to the just-written file. ===
    let path = read_add_infos(snapshot.as_ref(), engine.as_ref())?[0]
        .path
        .clone();
    let dv = DeletionVectorDescriptor {
        storage_type: DeletionVectorStorageType::PersistedRelative,
        path_or_inline_dv: "abcdefghijklmnopqrst".to_string(),
        offset: Some(7),
        size_in_bytes: 42,
        cardinality: 1,
    };
    let scan_files = get_scan_files(snapshot.clone(), engine.as_ref())?;
    let mut txn = begin_transaction_with(
        &helper,
        snapshot,
        engine.as_ref(),
        delta_kernel::transaction::UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?;
    helper.update_deletion_vectors(
        &mut txn,
        HashMap::from([(path, dv.clone())]),
        scan_files.into_iter().map(Ok),
        &state,
    )?;
    txn.ack_row_tracking_preservation();
    let snapshot = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    // === Step 4: Write a V2 sidecar checkpoint. ===
    snapshot.checkpoint(
        engine.as_ref(),
        &CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(None)),
    )?;

    // === Step 5: Read the sidecar parquet directly and assert protocol fields on the
    //     live add: `add.deletionVector.*`, `add.baseRowId`, `add.defaultRowCommitVersion`. ===
    let sidecars =
        list_sidecar_parquet_files(&std::path::Path::new(&table_path).join("_delta_log/_sidecars"));
    assert_eq!(sidecars.len(), 1, "default hint should produce one sidecar");
    let batch = read_parquet_file(&sidecars[0].path());
    let add = get_struct_column_from_record_batch(&batch, "add");
    let live = valid_row_indices(add, batch.num_rows());
    assert_eq!(live.len(), 1, "expected one live add in sidecar");
    let row = live[0];

    // Closures that read a leaf value at the given field path under `add`.
    let path_to_vec = |path: &[&str]| path.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let read_str = |path| resolve_struct_field::<StringArray>(add, &path_to_vec(path)).value(row);
    let read_i32 = |path| resolve_struct_field::<Int32Array>(add, &path_to_vec(path)).value(row);
    let read_i64 = |path| resolve_struct_field::<Int64Array>(add, &path_to_vec(path)).value(row);
    assert_eq!(read_str(&["deletionVector", "storageType"]), "u");
    assert_eq!(
        read_str(&["deletionVector", "pathOrInlineDv"]),
        dv.path_or_inline_dv
    );
    assert_eq!(read_i32(&["deletionVector", "offset"]), 7);
    assert_eq!(read_i32(&["deletionVector", "sizeInBytes"]), 42);
    assert_eq!(read_i64(&["deletionVector", "cardinality"]), 1);
    // `stage_deletion_vector_updates` preserves the original `baseRowId` (0 -- first file) and
    // `defaultRowCommitVersion` (1 -- version that first wrote the file).
    assert_eq!(read_i64(&["baseRowId"]), 0);
    assert_eq!(read_i64(&["defaultRowCommitVersion"]), 1);

    Ok(())
}

/// Verify the default `file_actions_per_sidecar_hint` (50_000): staging 60_000 add actions
/// across 60 batches of 1000 (so the splitter cuts cleanly at the 50k boundary) must
/// produce exactly 2 sidecar files.
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_v2_sidecar_default_hint_splits_at_50k(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    const PER_COMMIT: usize = 1_000;
    const COMMITS: usize = 60;

    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    // === Step 1: Create v2Checkpoint table. ===
    let txn = helper.build_txn(
        create_table(&table_path, get_simple_schema(), "Test/1.0", true)
            .with_table_properties([("delta.checkpointPolicy", "v2")]),
        engine.as_ref(),
    )?;
    let _ = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;

    // === Step 2: Run 60 commits of 1_000 synthetic adds each (60_000 total). ===
    let mut snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    for c in 0..COMMITS {
        let mut txn = begin_transaction_with(
            &helper,
            snapshot,
            engine.as_ref(),
            delta_kernel::transaction::UpdateTableOperation::Write,
            "test-engine",
            true,
            |builder| builder,
        )?;
        let paths: Vec<String> = (0..PER_COMMIT)
            .map(|i| format!("part-{c:03}-{i:04}.parquet"))
            .collect();
        // Each tuple is (path, size_bytes, modification_time, num_records).
        let files: Vec<(&str, i64, i64, Option<i64>)> = paths
            .iter()
            .map(|p| (p.as_str(), 100, 0, Some(1)))
            .collect();
        let metadata = add_file_metadata(&txn, files)?;
        helper.stage_file_additions(&mut txn, metadata, &state)?;
        snapshot = helper
            .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
            .unwrap_post_commit_snapshot();
    }

    // === Step 3: Sidecar checkpoint with default hint (None -> 50_000). ===
    snapshot.checkpoint(
        engine.as_ref(),
        &CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(None)),
    )?;

    // === Step 4: 50 commits' worth (50k adds) fills the first sidecar at the 50k hint;
    //     the remaining 10 commits (10k adds) go into the second sidecar. ===
    let sidecars_dir = std::path::Path::new(&table_path).join("_delta_log/_sidecars");
    let per_sidecar = assert_sidecars_contain_only_file_actions(&sidecars_dir);
    assert_eq!(
        per_sidecar,
        vec![(10_000, 0), (50_000, 0)],
        "per-sidecar (adds, removes) distribution"
    );
    assert_eq!(
        read_last_checkpoint(&table_path)["numOfAddFiles"].as_i64(),
        Some((PER_COMMIT * COMMITS) as i64),
    );

    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrossFeature {
    ColumnMapping,
    Partitioned,
    Clustered,
}

/// Schema shared across all `CrossFeature` variants: `id: int, value: string,
/// region: string`. The `region` column is used as the partition column in the
/// `Partitioned` variant; `id` is the clustering column in the `Clustered` variant.
fn cross_feature_schema() -> Arc<StructType> {
    schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
        nullable "region": STRING,
    }
}

/// Creates a V2 table for the given `features` and writes 3 commits totaling 6 rows
/// across 3 distinct `region` values, returning the post-write snapshot. All variants
/// share [`cross_feature_schema`] so the post-checkpoint scan can be asserted with the
/// same expected output.
async fn build_v2_table_with_feature<E: TaskExecutor>(
    helper: &impl TransactionTestHelper,
    table_path: &str,
    table_url: &url::Url,
    engine: &Arc<test_utils::delta_kernel_default_engine::DefaultEngine<E>>,
    features: &[CrossFeature],
) -> delta_kernel::Result<Arc<Snapshot>> {
    let state = helper.new_state(None);
    let schema = cross_feature_schema();

    let mut props: Vec<(&str, &str)> = vec![("delta.checkpointPolicy", "v2")];
    let mut layout: Option<DataLayout> = None;
    for feature in features {
        match feature {
            CrossFeature::ColumnMapping => {
                // As we are verifying sidecar works with column mapping, either name or id mode
                // is acceptable here.
                props.push(("delta.columnMapping.mode", "name"));
            }
            CrossFeature::Partitioned => {
                assert!(
                    layout.is_none(),
                    "Partitioned and Clustered are mutually exclusive"
                );
                layout = Some(DataLayout::partitioned(["region"]));
            }
            CrossFeature::Clustered => {
                assert!(
                    layout.is_none(),
                    "Partitioned and Clustered are mutually exclusive"
                );
                layout = Some(DataLayout::clustered(["id"]));
            }
        }
    }

    let mut builder =
        create_table(table_path, schema.clone(), "Test/1.0", true).with_table_properties(props);
    if let Some(layout) = layout {
        builder = builder.with_data_layout(layout);
    }
    let txn = helper.build_txn(builder, engine.as_ref())?;
    let _ = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;

    // For partitioned tables, the data batches must NOT include the partition column --
    // the partition value is supplied separately in `partition_values`.
    let partitioned = features.contains(&CrossFeature::Partitioned);
    let data_arrow_schema = if partitioned {
        let data_schema = schema! {
            nullable "id": INTEGER,
            nullable "value": STRING,
        };
        Arc::new(ArrowSchema::try_from_kernel(&data_schema).map_err(KernelError::from)?)
    } else {
        Arc::new(ArrowSchema::try_from_kernel(schema.as_ref()).map_err(KernelError::from)?)
    };

    let writes: [(&str, Vec<i32>, Vec<&str>); 3] = [
        ("east", vec![1, 2], vec!["a", "b"]),
        ("west", vec![3, 4], vec!["c", "d"]),
        ("north", vec![5, 6], vec!["e", "f"]),
    ];

    let mut snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    for (region, ids, values) in writes {
        let id_arr: ArrayRef = Arc::new(Int32Array::from(ids.clone()));
        let val_arr: ArrayRef = Arc::new(StringArray::from(values));
        let columns: Vec<ArrayRef> = if partitioned {
            vec![id_arr, val_arr]
        } else {
            let region_arr: ArrayRef = Arc::new(StringArray::from(vec![region; ids.len()]));
            vec![id_arr, val_arr, region_arr]
        };
        let batch =
            RecordBatch::try_new(data_arrow_schema.clone(), columns).map_err(KernelError::from)?;
        let pv = if partitioned {
            HashMap::from([("region".to_string(), Scalar::from(region))])
        } else {
            HashMap::new()
        };
        snapshot = write_batch_to_table(helper, &snapshot, engine.as_ref(), batch, pv).await?;
    }

    Ok(snapshot)
}

#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uuid_checkpoint_round_trip_and_competing_roots(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // GIVEN: Writers start from the same V2 snapshot with one data file.
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    let schema = schema_ref! { nullable "value": INTEGER };
    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true)
            .with_table_properties([("delta.checkpointPolicy", "v2")]),
        engine.as_ref(),
    )?;
    let _ = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;

    let snapshot0 = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let snapshot = insert_data_and_load(
        &helper,
        snapshot0,
        &engine,
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
    )
    .await?;
    let version = snapshot.version();

    // WHEN: The first writer opts into a UUID Parquet root with sidecars.
    let spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions {
        naming: V2CheckpointNaming::UuidParquet,
        ..V2CheckpointOptions::with_sidecars(None)
    });
    let (_, checkpointed) = snapshot.checkpoint(engine.as_ref(), &spec)?;
    let reloaded = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;

    // THEN: Both snapshots select the published root and read the same rows.
    let hint = read_last_checkpoint(&table_path);
    let root_name = hint["v2Checkpoint"]["path"].as_str().unwrap();
    let uuid = root_name
        .strip_prefix(&format!("{version:020}.checkpoint."))
        .and_then(|name| name.strip_suffix(".parquet"))
        .unwrap();
    assert!(uuid::Uuid::parse_str(uuid).is_ok());
    for current in [checkpointed, reloaded] {
        let segment = current.log_segment();
        assert_eq!(segment.checkpoint_version, Some(version));
        assert_eq!(segment.listed.checkpoint_parts.len(), 1);
        assert_eq!(segment.listed.checkpoint_parts[0].filename, root_name);
        assert!(segment.listed.ascending_commit_files.is_empty());
        let last_checkpoint_hint = current
            .reader()
            .get_last_checkpoint_hint(engine.as_ref())?
            .unwrap();
        assert_eq!(
            last_checkpoint_hint.v2_checkpoint().unwrap().path(),
            root_name
        );
        assert_eq!(last_checkpoint_hint.num_add_files(), Some(1));
        assert_eq!(last_checkpoint_hint.estimated_num_sidecars(), Some(1));
        assert_eq!(last_checkpoint_hint.size(), 5);
        let scan = current.scan_builder().build()?;
        let batches = read_scan(&scan, engine.clone() as Arc<dyn Engine>)?;
        assert_batches_sorted_eq!(
            vec![
                "+-------+",
                "| value |",
                "+-------+",
                "| 1     |",
                "| 2     |",
                "| 3     |",
                "+-------+"
            ],
            &batches
        );
    }

    // WHEN: Two more writers publish a distinct UUID root and then a classic root.
    let (_, other) = snapshot.checkpoint(engine.as_ref(), &spec)?;
    let other_name = &other.log_segment().listed.checkpoint_parts[0].filename;
    assert_ne!(other_name, root_name);
    let (_, classic) = snapshot.checkpoint(engine.as_ref(), &CheckpointSpec::default())?;
    assert_eq!(
        classic.log_segment().listed.checkpoint_parts[0].filename,
        format!("{version:020}.checkpoint.parquet")
    );
    let classic_hint = read_last_checkpoint(&table_path);
    assert_eq!(classic_hint["version"], version);
    assert!(classic_hint.get("parts").is_none());
    assert!(classic_hint.get("v2Checkpoint").is_none());

    // THEN: The greatest UUID filename wins. The classic hint belongs to a different root.
    let selected = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let segment = selected.log_segment();
    assert_eq!(segment.checkpoint_version, Some(version));
    assert_eq!(segment.listed.checkpoint_parts.len(), 1);
    assert_eq!(
        segment.listed.checkpoint_parts[0].filename,
        root_name.max(other_name.as_str())
    );
    assert!(segment.checkpoint_hint().is_none());
    assert!(
        selected
            .reader()
            .get_last_checkpoint_hint(engine.as_ref())?
            .is_none()
    );
    let scan = selected.scan_builder().build()?;
    let batches = read_scan(&scan, engine.clone() as Arc<dyn Engine>)?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    Ok(())
}
