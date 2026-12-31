//! Read a small table with/without deletion vectors.
//! Must run at the root of the crate
use std::collections::HashMap;
use std::ops::Add;
use std::path::PathBuf;
use std::sync::Arc;

use delta_kernel::actions::deletion_vector_writer::KernelDeletionVector;
use delta_kernel::actions::{NUM_RECORDS, TIGHT_BOUNDS};
use delta_kernel::arrow::array::{BooleanArray, Int64Array, StructArray};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::object_store::{ObjectStore, ObjectStoreExt as _};
use delta_kernel::scan::StatsOptions;
use delta_kernel::schema::schema_ref;
use delta_kernel::snapshot::SnapshotRef;
use delta_kernel::transaction::{CommitResult, UpdateTableOperation};
use delta_kernel::{
    Engine, EngineData, KernelError, KernelResult, Result, ResultIterator, Snapshot,
};
use itertools::Itertools;
use rstest::rstest;
use tempfile::tempdir;
use test_utils::rstest_reuse::apply;
use test_utils::{
    IntoArray, TransactionTestHelper, add_commit, add_file_metadata,
    create_default_engine_mt_executor, create_table, engine_store_setup, generate_batch,
    into_record_batch, read_actions_from_commit, record_batch_to_bytes, test_all_txn_modes,
};

use crate::common::write_utils::{
    create_dv_update_transaction, get_scan_files, resolve_struct_field,
    write_deletion_vector_to_store,
};

/// Helper to write a parquet file with the given data to the table.
/// Returns the file path (relative to table root) that was written.
async fn write_parquet_file(
    store: &Arc<dyn delta_kernel::object_store::ObjectStore>,
    table_url: &url::Url,
    file_suffix: &str,
    data: &delta_kernel::arrow::record_batch::RecordBatch,
) -> KernelResult<(String, usize)> {
    use delta_kernel::object_store::path::Path as ObjectStorePath;

    let parquet_data = record_batch_to_bytes(data);
    let parquet_data_len = parquet_data.len();
    let data_file_path = format!("data_file_{file_suffix}.parquet");

    // Construct the full object store path for the parquet file
    let data_url = table_url.join(&data_file_path)?;
    let data_object_path = ObjectStorePath::from_url_path(data_url.path())?;
    store.put(&data_object_path, parquet_data.into()).await?;

    Ok((data_file_path, parquet_data_len))
}

fn count_total_scan_rows(
    scan_result_iter: impl ResultIterator<Box<dyn EngineData>>,
) -> Result<usize> {
    scan_result_iter
        .map(|result| Ok(result?.len()))
        .fold_ok(0, Add::add)
}

#[test_log::test(rstest::rstest)]
#[case::with_dv("./tests/data/table-with-dv-small/", 8)]
#[case::without_dv("./tests/data/table-without-dv-small/", 10)]
fn test_table_scan(
    #[case] table_path: &str,
    #[case] expected_rows: usize,
) -> delta_kernel::Result<()> {
    let path = std::fs::canonicalize(PathBuf::from(table_path)).map_err(KernelError::from)?;
    let url = url::Url::from_directory_path(path).unwrap();
    let engine = test_utils::create_default_engine(&url)?;

    let snapshot = Snapshot::builder_for(url).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;

    let stream = scan.execute(engine)?;
    let total_rows = count_total_scan_rows(stream)?;
    assert_eq!(total_rows, expected_rows);
    Ok(())
}

/// Helper to verify that scan results match expected ids and values (after sorting).
/// Extracts int32 id column and string value column from batches and compares with expected.
fn verify_sorted_scan_results(
    batches: Vec<delta_kernel::arrow::record_batch::RecordBatch>,
    expected_ids: Vec<i32>,
    expected_values: &[&str],
) -> KernelResult<()> {
    use delta_kernel::arrow::array::{Array, Int32Array, StringArray};

    // Extract actual ids and values from batches
    let mut actual_ids = Vec::new();
    let mut actual_values = Vec::new();

    for batch in batches {
        let id_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let val_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        for i in 0..batch.num_rows() {
            actual_ids.push(id_col.value(i));
            actual_values.push(val_col.value(i).to_string());
        }
    }

    // Sort and compare ids
    actual_ids.sort();
    assert_eq!(
        actual_ids, expected_ids,
        "IDs should match expected non-deleted rows"
    );

    // Sort and compare values
    actual_values.sort();
    let mut expected_values_sorted = expected_values
        .iter()
        .map(|s| s.to_string())
        .collect::<Vec<_>>();
    expected_values_sorted.sort();
    assert_eq!(
        actual_values, expected_values_sorted,
        "Values should match expected non-deleted rows"
    );

    Ok(())
}

/// End-to-end test that:
/// 1. Creates a table with deletion vector support
/// 2. Writes a parquet file with actual data rows
/// 3. Creates deletion vectors marking specific rows as deleted
/// 4. Writes the deletion vectors to a file using StreamingDeletionVectorWriter
/// 5. Commits the deletion vectors in a transaction
/// 6. Verifies that scanning only returns non-deleted rows
#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_write_deletion_vectors_end_to_end(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let _ = tracing_subscriber::fmt::try_init();

    // Create a table schema with id and value columns
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };

    // Setup table with deletion vector support
    let temp_dir = tempdir().map_err(KernelError::from)?;
    let base_url = url::Url::from_directory_path(temp_dir.path()).unwrap();
    let (store, engine, table_url) = engine_store_setup("test_table", Some(&base_url));
    let engine = Arc::new(engine);

    // Create table with DV support (protocol 3/7 with deletionVectors feature)
    create_table(
        store.clone(),
        table_url.clone(),
        schema.clone(),
        &[],
        true, // use_37_protocol
        vec!["deletionVectors"],
        vec!["deletionVectors"],
    )
    .await?;

    // Step 1: Create and write two parquet files
    let data_batch_1 = generate_batch(vec![
        ("id", vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9].into_arrow_array()),
        (
            "value",
            vec!["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"].into_arrow_array(),
        ),
    ])
    .map_err(KernelError::from)?;

    let data_batch_2 = generate_batch(vec![
        (
            "id",
            vec![10, 11, 12, 13, 14, 15, 16, 17, 18, 19].into_arrow_array(),
        ),
        (
            "value",
            vec!["k", "l", "m", "n", "o", "p", "q", "r", "s", "t"].into_arrow_array(),
        ),
    ])
    .map_err(KernelError::from)?;

    let (data_file_path_1, parquet_data_len_1) =
        write_parquet_file(&store, &table_url, "1", &data_batch_1).await?;
    let (data_file_path_2, parquet_data_len_2) =
        write_parquet_file(&store, &table_url, "2", &data_batch_2).await?;

    // Step 2: Add both files to the table via a transaction
    let mut txn = helper.build_txn(
        Snapshot::builder_for(table_url.clone())
            .build(engine.as_ref())?
            .update_table(UpdateTableOperation::Write, "test engine", true),
        engine.as_ref(),
    )?;

    // Create add file metadata for both files
    let add_metadata = add_file_metadata(
        &txn,
        vec![
            (
                &data_file_path_1,
                parquet_data_len_1 as i64,
                1000000,
                Some(10),
            ),
            (
                &data_file_path_2,
                parquet_data_len_2 as i64,
                1000000,
                Some(10),
            ),
        ],
    )?;

    helper.stage_file_additions(&mut txn, add_metadata, &state)?;
    let commit_result = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;
    assert!(matches!(commit_result, CommitResult::Committed(_)));

    // Step 3: Verify we can read all 20 rows before deletion
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;

    let scan = snapshot.scan_builder().build()?;
    let stream = scan.execute(engine.clone())?;
    let total_rows_before = count_total_scan_rows(stream)?;
    assert_eq!(total_rows_before, 20, "Should have 20 rows before deletion");

    // Step 4: First deletion - Apply DV only to the first file (delete rows 2, 5, and 7)
    // Define deletion indexes in one place to avoid duplication
    const FILE1_FIRST_DELETE_INDEXES: [u64; 3] = [2, 5, 7];
    const FILE1_SECOND_DELETE_INDEX: u64 = 1;
    const FILE2_DELETE_INDEXES: [u64; 2] = [2, 5];

    let mut dv_file1_first = KernelDeletionVector::new();
    dv_file1_first.add_deleted_row_indexes(FILE1_FIRST_DELETE_INDEXES);

    // Step 5: Update deletion vectors for first file only
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mut txn = create_dv_update_transaction(&helper, &table_url, engine.as_ref())?;
    let write_context = txn.write_state()?.write_context_builder().build()?;
    let dv_descriptor_1 =
        write_deletion_vector_to_store(&store, &write_context, dv_file1_first, "").await?;
    let scan_files = get_scan_files(snapshot.clone(), engine.as_ref())?;

    let mut dv_map = HashMap::new();
    dv_map.insert(data_file_path_1.clone(), dv_descriptor_1);

    helper.update_deletion_vectors(&mut txn, dv_map, scan_files.into_iter().map(Ok), &state)?;
    let commit_result = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;
    assert!(matches!(commit_result, CommitResult::Committed(_)));

    // Step 6: Verify first deletion - should have 17 rows (7 from file 1 + 10 from file 2)
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let stream = scan.execute(engine.clone())?;

    let total_rows_after_first_delete = count_total_scan_rows(stream)?;
    assert_eq!(
        total_rows_after_first_delete, 17,
        "Should have 17 rows after deleting 3 rows from first file"
    );

    // Step 7: Second deletion - Delete row 1 from file 1 and rows 12, 15 from file 2
    let mut dv_file1_second = KernelDeletionVector::new();
    dv_file1_second.add_deleted_row_indexes(FILE1_FIRST_DELETE_INDEXES); // Previous deletions
    dv_file1_second.add_deleted_row_indexes([FILE1_SECOND_DELETE_INDEX]); // Additional deletion

    let mut dv_file2 = KernelDeletionVector::new();
    dv_file2.add_deleted_row_indexes(FILE2_DELETE_INDEXES); // Delete rows at indices 2 and 5 (ids
    // 12, 15)

    // Step 8: Update deletion vectors for both files
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mut txn = create_dv_update_transaction(&helper, &table_url, engine.as_ref())?;
    let write_context = txn.write_state()?.write_context_builder().build()?;

    // Write deletion vectors for both files
    let dv_descriptor_1_second =
        write_deletion_vector_to_store(&store, &write_context, dv_file1_second, "").await?;
    let dv_descriptor_2 =
        write_deletion_vector_to_store(&store, &write_context, dv_file2, "").await?;

    let mut dv_map1 = HashMap::new();
    dv_map1.insert(data_file_path_1.clone(), dv_descriptor_1_second);
    let mut dv_map2 = HashMap::new();
    dv_map2.insert(data_file_path_2.clone(), dv_descriptor_2);

    // Test multiple calls
    helper.update_deletion_vectors(
        &mut txn,
        dv_map1,
        get_scan_files(snapshot.clone(), engine.as_ref())?
            .into_iter()
            .map(Ok),
        &state,
    )?;
    // An empty scan between updates must leave the staged files and their schema intact.
    helper.update_deletion_vectors(&mut txn, HashMap::new(), std::iter::empty(), &state)?;
    helper.update_deletion_vectors(
        &mut txn,
        dv_map2,
        get_scan_files(snapshot.clone(), engine.as_ref())?
            .into_iter()
            .map(Ok),
        &state,
    )?;
    let commit_result = helper.commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?;
    assert!(matches!(commit_result, CommitResult::Committed(_)));

    // Step 9: Verify final deletion - should have 14 rows (6 from file 1 + 8 from file 2)
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let stream = scan.execute(engine.clone())?;

    // Collect all rows to verify content
    let batches: Vec<_> = stream
        .map(|result| result.map(into_record_batch))
        .collect::<Result<Vec<_>>>()?;

    // Verify the correct rows remain
    // File 1: all except 1, 2, 5, 7 => 0, 3, 4, 6, 8, 9
    // File 2: all except 12, 15 (indices 2, 5) => 10, 11, 13, 14, 16, 17, 18, 19
    let expected_ids = vec![0, 3, 4, 6, 8, 9, 10, 11, 13, 14, 16, 17, 18, 19];
    let expected_values = [
        "a", "d", "e", "g", "i", "j", "k", "l", "n", "o", "q", "r", "s", "t",
    ];

    // Verify the correct rows remain using helper
    verify_sorted_scan_results(batches, expected_ids, &expected_values)?;

    Ok(())
}

/// Commits a DV update that gives each `(path, deleted row indexes)` file a new deletion vector,
/// starting from `snapshot`, and returns the post-commit snapshot.
async fn commit_deletion_vectors(
    store: &Arc<dyn ObjectStore>,
    engine: &dyn Engine,
    snapshot: &SnapshotRef,
    deletions: &[(&str, &[u64])],
) -> delta_kernel::Result<SnapshotRef> {
    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Delete, "test engine", true)
        .build(engine)?;
    let write_context = txn.write_state()?.write_context_builder().build()?;
    let mut dv_map = HashMap::new();
    for (path, rows) in deletions {
        let mut dv = KernelDeletionVector::new();
        dv.add_deleted_row_indexes(rows.iter().copied());
        let descriptor = write_deletion_vector_to_store(store, &write_context, dv, "").await?;
        dv_map.insert(path.to_string(), descriptor);
    }
    txn.stage_deletion_vector_updates(
        dv_map,
        get_scan_files(snapshot.clone(), engine)?
            .into_iter()
            .map(Ok),
    )?;
    Ok(txn
        .commit(engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot())
}

/// The `(numDeletionVectorsOpt, numDeletedRecordsOpt)` totals of the snapshot's CRC.
fn deletion_vector_totals(snapshot: &SnapshotRef) -> (Option<i64>, Option<i64>) {
    let crc = snapshot
        .crc_at_version()
        .expect("snapshot should hold a CRC");
    (crc.num_deletion_vectors(), crc.num_deleted_records())
}

/// Asserts that the snapshot CRC's deleted-record histogram starts with `bins` and is zero in the
/// remaining bins.
fn assert_deleted_record_bins(snapshot: &SnapshotRef, bins: &[i64]) {
    let mut expected = vec![0; 10];
    expected[..bins.len()].copy_from_slice(bins);
    let histogram = snapshot
        .crc_at_version()
        .expect("snapshot should hold a CRC")
        .deleted_record_counts_histogram()
        .expect("CRC should hold a deleted-record histogram");
    assert_eq!(histogram.deleted_record_counts(), expected);
}

#[tokio::test]
async fn test_crc_tracks_deletion_vector_totals_across_commits() -> delta_kernel::Result<()> {
    // GIVEN: a DV-enabled table with two 10-row files and a v1 CRC resolved from table state.
    let schema = schema_ref! { nullable "id": INTEGER };
    let temp_dir = tempdir().map_err(KernelError::from)?;
    let base_url = url::Url::from_directory_path(temp_dir.path()).unwrap();
    let (store, engine, table_url) = engine_store_setup("test_table", Some(&base_url));
    create_table(
        store.clone(),
        table_url.clone(),
        schema,
        &[],
        true,
        vec!["deletionVectors"],
        vec!["deletionVectors"],
    )
    .await?;
    let data = generate_batch(vec![(
        "id",
        (0..10).collect::<Vec<i32>>().into_arrow_array(),
    )])
    .map_err(KernelError::from)?;
    let (path_1, len_1) = write_parquet_file(&store, &table_url, "1", &data).await?;
    let (path_2, len_2) = write_parquet_file(&store, &table_url, "2", &data).await?;
    let new_files = |txn: &delta_kernel::transaction::Transaction, files: &[(&str, usize)]| {
        create_add_files_metadata(
            txn.add_files_schema(),
            files
                .iter()
                .map(|(path, len)| (*path, *len as i64, 1_000_000, Some(10)))
                .collect(),
        )
    };
    let mut txn = Snapshot::builder_for(table_url.clone())
        .build(&engine)?
        .update_table(UpdateTableOperation::Write, "test engine", true)
        .build(&engine)?;
    txn.stage_file_additions(new_files(&txn, &[(&path_1, len_1), (&path_2, len_2)])?);
    let (_, snapshot) = txn
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot()
        .write_checksum(&engine)?;
    assert_eq!(deletion_vector_totals(&snapshot), (Some(0), Some(0)));
    assert_deleted_record_bins(&snapshot, &[2]);

    // WHEN: v2 deletes 9 rows of file 1.
    let rows: Vec<u64> = (0..9).collect();
    let snapshot = commit_deletion_vectors(&store, &engine, &snapshot, &[(&path_1, &rows)]).await?;
    // THEN: the post-commit CRC counts file 1's DV, which moves file 1 from bin 0 to bin 1.
    assert_eq!(deletion_vector_totals(&snapshot), (Some(1), Some(9)));
    assert_deleted_record_bins(&snapshot, &[1, 1]);

    // WHEN: v3 replaces file 1's DV with a 10-row DV and gives file 2 a 2-row DV.
    let all_rows: Vec<u64> = (0..10).collect();
    let snapshot = commit_deletion_vectors(
        &store,
        &engine,
        &snapshot,
        &[(&path_1, &all_rows), (&path_2, &[2, 5])],
    )
    .await?;
    // THEN: the replaced DV is subtracted before the new one is added, so file 1 moves from bin 1
    // to bin 2 and file 2 from bin 0 to bin 1.
    assert_eq!(deletion_vector_totals(&snapshot), (Some(2), Some(12)));
    assert_deleted_record_bins(&snapshot, &[0, 1, 1]);

    // WHEN: v4 adds a file without a DV.
    let (path_3, len_3) = write_parquet_file(&store, &table_url, "3", &data).await?;
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test engine", true)
        .build(&engine)?;
    txn.stage_file_additions(new_files(&txn, &[(&path_3, len_3)])?);
    let snapshot = txn
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    // THEN: the totals are unchanged and the new file counts in bin 0.
    assert_eq!(deletion_vector_totals(&snapshot), (Some(2), Some(12)));
    assert_deleted_record_bins(&snapshot, &[1, 1, 1]);

    // WHEN: v5 removes every file.
    let mut txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Delete, "test engine", true)
        .build(&engine)?;
    for scan_files in get_scan_files(snapshot, &engine)? {
        txn.stage_file_removals(scan_files);
    }
    let snapshot = txn
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    // THEN: the removed files' DVs are subtracted, leaving known zeros.
    assert_eq!(deletion_vector_totals(&snapshot), (Some(0), Some(0)));
    assert_deleted_record_bins(&snapshot, &[]);
    Ok(())
}

/// A DV blob is byte-identical in a Delta DV file and an Iceberg Puffin file; only the framing
/// differs. Scans a table whose log references a Puffin-framed DV and confirms the deleted rows are
/// filtered.
#[tokio::test]
async fn test_scan_reads_puffin_framed_deletion_vector()
-> KernelResult<(), Box<dyn std::error::Error>> {
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };

    let temp_dir = tempdir()?;
    let base_url = url::Url::from_directory_path(temp_dir.path()).unwrap();
    let (store, engine, table_url) = engine_store_setup("test_table", Some(&base_url));
    let engine = Arc::new(engine);

    // v0: protocol 3/7 + metadata with the deletionVectors feature.
    create_table(
        store.clone(),
        table_url.clone(),
        schema.clone(),
        &[],
        true,
        vec!["deletionVectors"],
        vec!["deletionVectors"],
    )
    .await?;

    // A 10-row data file: ids 0..=9.
    let data = generate_batch(vec![
        ("id", vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9].into_arrow_array()),
        (
            "value",
            vec!["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"].into_arrow_array(),
        ),
    ])?;
    let (data_file_path, data_len) = write_parquet_file(&store, &table_url, "1", &data).await?;

    // A real Iceberg Puffin file (produced by iceberg-rust's PuffinWriter) holding a
    // `deletion-vector-v1` blob that deletes row positions 0 and 9.
    let puffin =
        std::fs::read("./tests/data/deletion-vector-puffin/deletion-vector-61d16c75.puffin")?;
    let dv_url = table_url.join("deletion_vectors/dv.puffin")?;
    let dv_object_path = delta_kernel::object_store::path::Path::from_url_path(dv_url.path())?;
    store.put(&dv_object_path, puffin.into()).await?;

    // v1: add the data file, pointing its deletionVector at the Puffin file. The blob starts after
    // the 4-byte magic (offset 4); sizeInBytes/cardinality match the fixture blob.
    let add = serde_json::json!({
        "add": {
            "path": data_file_path,
            "partitionValues": {},
            "size": data_len as i64,
            "modificationTime": 1,
            "dataChange": true,
            "stats": "{\"numRecords\":10}",
            "deletionVector": {
                "storageType": "p",
                "pathOrInlineDv": dv_url.to_string(),
                "offset": 4,
                "sizeInBytes": 36,
                "cardinality": 2,
            },
        }
    });
    add_commit(
        table_url.as_str(),
        store.as_ref(),
        1,
        serde_json::to_string(&add)?,
    )
    .await?;

    // Positions 0 and 9 are deleted, so ids 1..=8 survive.
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let batches: Vec<_> = scan
        .execute(engine.clone())?
        .map(|result| result.map(into_record_batch))
        .collect::<Result<Vec<_>>>()?;
    verify_sorted_scan_results(
        batches,
        vec![1, 2, 3, 4, 5, 6, 7, 8],
        &["b", "c", "d", "e", "f", "g", "h", "i"],
    )?;

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::tight_bounds_true(Some(true))]
#[case::tight_bounds_false(Some(false))]
#[case::tight_bounds_absent(None)]
#[tokio::test(flavor = "multi_thread")]
async fn test_dv_update_stats_tight_bound(
    helper: impl TransactionTestHelper,
    #[case] initial_tight_bounds: Option<bool>,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    // Nested schema: a `point` struct with two leaf columns.
    let schema = schema_ref! {
        nullable "point": { nullable "x": INTEGER, nullable "y": INTEGER },
    };

    let temp_dir = tempdir().map_err(KernelError::from)?;
    let base_url = url::Url::from_directory_path(temp_dir.path()).unwrap();
    let (store, engine, table_url) = engine_store_setup("test_table", Some(&base_url));
    let engine = Arc::new(engine);

    // Hand-write v0 as create table doesn't support `delta.checkpoint.writeStatsAsStruct`.
    std::fs::create_dir_all(table_url.to_file_path().unwrap()).map_err(KernelError::from)?;
    let protocol = serde_json::json!({
        "protocol": {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"],
            "writerFeatures": ["deletionVectors"],
        }
    });
    let metadata = serde_json::json!({
        "metaData": {
            "id": "test_id",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": serde_json::to_string(&schema).map_err(KernelError::from)?,
            "partitionColumns": [],
            "configuration": {
                "delta.enableDeletionVectors": "true",
                "delta.checkpoint.writeStatsAsStruct": "true",
            },
            "createdTime": 1677811175819u64,
        }
    });
    let v0 = format!(
        "{}\n{}\n",
        serde_json::to_string(&protocol).map_err(KernelError::from)?,
        serde_json::to_string(&metadata).map_err(KernelError::from)?
    );
    add_commit(table_url.as_str(), store.as_ref(), 0, v0).await?;

    // Commit an Add at v1 with hand-crafted nested stats and the parameterized `tightBounds`.
    // Kernel inserts always set tightBounds: true, so we handcraft the commit here.
    let data_file_path = "data_file_1.parquet";
    let mut stats = serde_json::json!({
        "numRecords": 10,
        "nullCount": {"point": {"x": 0, "y": 2}},
        "minValues": {"point": {"x": 1, "y": 5}},
        "maxValues": {"point": {"x": 100, "y": 50}},
    });
    if let Some(tb) = initial_tight_bounds {
        stats["tightBounds"] = serde_json::Value::Bool(tb);
    }
    let stats_str = serde_json::to_string(&stats).map_err(KernelError::from)?;
    let add = serde_json::json!({
        "add": {
            "path": data_file_path,
            "partitionValues": {},
            "size": 1000,
            "modificationTime": 1,
            "dataChange": true,
            "stats": stats_str,
        }
    });
    add_commit(
        table_url.as_str(),
        store.as_ref(),
        1,
        serde_json::to_string(&add).map_err(KernelError::from)?,
    )
    .await?;

    // Apply a DV to the file and commit.
    let mut dv = KernelDeletionVector::new();
    dv.add_deleted_row_indexes([3u64]);
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mut txn = create_dv_update_transaction(&helper, &table_url, engine.as_ref())?;
    let write_context = txn.write_state()?.write_context_builder().build()?;
    let dv_descriptor = write_deletion_vector_to_store(&store, &write_context, dv, "").await?;

    let scan_files = get_scan_files(snapshot, engine.as_ref())?;
    let mut dv_map = HashMap::new();
    dv_map.insert(data_file_path.to_string(), dv_descriptor);
    helper.update_deletion_vectors(&mut txn, dv_map, scan_files.into_iter().map(Ok), &state)?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    // The new AddFile must report tightBounds: false while preserving every other stats field.
    let v2_adds = read_actions_from_commit(&table_url, 2, "add")?;
    assert_eq!(v2_adds.len(), 1, "expected exactly one add at v2");
    let add_stats: serde_json::Value = serde_json::from_str(
        v2_adds[0]["stats"]
            .as_str()
            .expect("add stats should be a JSON string"),
    )
    .map_err(KernelError::from)?;
    assert_eq!(
        add_stats["tightBounds"].as_bool(),
        Some(false),
        "DV-update add must report tightBounds: false regardless of the original value"
    );
    assert_eq!(add_stats["numRecords"], stats["numRecords"]);
    assert_eq!(
        add_stats["nullCount"], stats["nullCount"],
        "nested nullCount must survive verbatim"
    );
    assert_eq!(
        add_stats["minValues"], stats["minValues"],
        "nested minValues must survive verbatim"
    );
    assert_eq!(
        add_stats["maxValues"], stats["maxValues"],
        "nested maxValues must survive verbatim"
    );

    // The paired RemoveFile must preserve the original stats unchanged.
    let v2_removes = read_actions_from_commit(&table_url, 2, "remove")?;
    assert_eq!(v2_removes.len(), 1, "expected exactly one remove at v2");
    let remove_stats: serde_json::Value = serde_json::from_str(
        v2_removes[0]["stats"]
            .as_str()
            .expect("remove stats should be a JSON string"),
    )
    .map_err(KernelError::from)?;
    assert_eq!(
        remove_stats["tightBounds"].as_bool(),
        initial_tight_bounds,
        "remove action must preserve the original tightBounds unchanged"
    );

    // Checkpoint and validate the tightBounds of stats_parsed.
    let snapshot_v2 = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mt_engine = create_default_engine_mt_executor(&table_url)?;
    snapshot_v2.checkpoint(mt_engine.as_ref(), None)?;

    let ckpt_snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let scan = ckpt_snapshot
        .scan_builder()
        .with_stats(StatsOptions::all())
        .build()?;
    let mut checked_stats_parsed = false;
    for scan_metadata in scan.scan_metadata(engine.as_ref())? {
        let (data, selection_vector) = scan_metadata?.scan_files.into_parts();
        let batch: RecordBatch = ArrowEngineData::try_from_engine_data(data)?.into();
        let batch_struct = StructArray::from(batch.clone());
        let tight_bounds: &BooleanArray =
            resolve_struct_field(&batch_struct, &["stats_parsed".into(), TIGHT_BOUNDS.into()]);
        let num_records: &Int64Array =
            resolve_struct_field(&batch_struct, &["stats_parsed".into(), NUM_RECORDS.into()]);
        for (i, &selected) in selection_vector.iter().enumerate().take(batch.num_rows()) {
            if !selected {
                continue;
            }
            assert!(
                !tight_bounds.value(i),
                "checkpoint stats_parsed.tightBounds must be false after a DV update"
            );
            assert_eq!(
                num_records.value(i),
                10,
                "checkpoint stats_parsed.numRecords must be preserved"
            );
            checked_stats_parsed = true;
        }
    }
    assert!(
        checked_stats_parsed,
        "expected at least one selected file with stats_parsed in the checkpoint"
    );

    Ok(())
}
