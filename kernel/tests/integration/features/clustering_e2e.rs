//! End-to-end integration tests for clustered tables.
//!
//! These tests exercise the full lifecycle: create table with clustering columns,
//! write data, commit, checkpoint, and verify the data and clustering metadata
//! are preserved throughout.

use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT, NUM_RECORDS};
use delta_kernel::arrow::array::{ArrayRef, Int32Array};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::expressions::column_name;
use delta_kernel::schema::schema_ref;
use delta_kernel::snapshot::Snapshot;
use delta_kernel::transaction::CommitResult;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use rstest::rstest;
use test_utils::rstest_reuse::apply;
use test_utils::transaction::prelude::*;
use test_utils::{
    IntoArray, commit_modes, generate_batch, read_add_infos, read_scan, test_table_setup_mt,
};

/// Full lifecycle: create a clustered table, write data, verify stats include clustering columns,
/// checkpoint, and verify clustering metadata and data survive. When `use_fresh_snapshot` is true,
/// the write happens via a fresh snapshot (simulating a separate session that did not create the
/// table).
#[apply(commit_modes)]
#[case::post_commit_snapshot(false)]
#[case::fresh_snapshot(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_clustered_table_write_and_checkpoint(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] use_fresh_snapshot: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "name": STRING,
        nullable "city": STRING,
    };
    let expected_clustering = vec![column_name!("id"), column_name!("city")];

    // Create table clustered on "id" and "city"
    let create_result = create_table(&table_path, schema, "Test/1.0", true)
        .with_data_layout(DataLayout::Clustered {
            columns: expected_clustering.clone(),
        })
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?
        .commit_in(&txn_mode, engine.as_ref())?;

    let snapshot = if use_fresh_snapshot {
        // Open a fresh snapshot (as if a different process is writing)
        let table_url = delta_kernel::try_parse_uri(&table_path)?;
        Snapshot::builder_for(table_url).build(engine.as_ref())?
    } else {
        match create_result {
            CommitResult::Committed(committed) => committed
                .post_commit_snapshot()
                .expect("post-commit snapshot should exist")
                .clone(),
            other => panic!("Expected Committed, got: {other:?}"),
        }
    };

    // First write: 3 rows
    let batch = generate_batch(vec![
        ("id", vec![1, 2, 3].into_arrow_array()),
        ("name", vec!["alice", "bob", "charlie"].into_arrow_array()),
        (
            "city",
            vec!["seattle", "portland", "seattle"].into_arrow_array(),
        ),
    ])?;
    let snapshot = txn_mode
        .write_batch_to_table(&snapshot, engine.as_ref(), batch, HashMap::new())
        .await?;
    assert_eq!(snapshot.version(), 1);

    // Second write: 2 more rows
    let batch = generate_batch(vec![
        ("id", vec![4, 5].into_arrow_array()),
        ("name", vec!["dave", "eve"].into_arrow_array()),
        ("city", vec!["austin", "portland"].into_arrow_array()),
    ])?;
    let snapshot = txn_mode
        .write_batch_to_table(&snapshot, engine.as_ref(), batch, HashMap::new())
        .await?;
    assert_eq!(snapshot.version(), 2);

    // Verify stats include all clustering columns
    let add_infos = read_add_infos(&snapshot, engine.as_ref())?;
    assert!(!add_infos.is_empty());
    for info in &add_infos {
        let stats = info.stats.as_ref().expect("Add action should have stats");
        for col in &expected_clustering {
            let col_name = col.to_string();
            assert!(
                stats[MIN_VALUES].get(&col_name).is_some(),
                "Stats should include minValues for clustering column '{col_name}'"
            );
            assert!(
                stats[MAX_VALUES].get(&col_name).is_some(),
                "Stats should include maxValues for clustering column '{col_name}'"
            );
        }
    }

    // Verify data readable before checkpoint
    let scan = snapshot.clone().scan_builder().build()?;
    let batches = read_scan(&scan, engine.clone())?;
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);

    // Checkpoint
    snapshot.checkpoint(engine.as_ref(), None)?;

    // Load fresh snapshot from checkpoint and verify everything survived
    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let fresh = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(fresh.version(), 2);
    let scan = fresh.clone().scan_builder().build()?;
    let batches = read_scan(&scan, engine.clone())?;
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);

    // Verify stats still include clustering columns after checkpoint
    let add_infos = read_add_infos(&fresh, engine.as_ref())?;
    assert!(!add_infos.is_empty());
    for info in &add_infos {
        let stats = info.stats.as_ref().expect("Add action should have stats");
        for col in &expected_clustering {
            let col_name = col.to_string();
            assert!(
                stats[MIN_VALUES].get(&col_name).is_some(),
                "Stats should include minValues for clustering column '{col_name}' after checkpoint"
            );
            assert!(
                stats[MAX_VALUES].get(&col_name).is_some(),
                "Stats should include maxValues for clustering column '{col_name}' after checkpoint"
            );
        }
    }

    Ok(())
}

/// Regression test: writing a batch where a clustering column has ALL null values should succeed.
///
/// `collect_stats` emits null-valued min/max entries for all-null columns, allowing
/// `StatsColumnVerifier` to find the field and confirm `nullCount == numRecords`. The JSON
/// serializer omits null fields on disk, matching Spark's `ignoreNullFields` behavior.
#[apply(commit_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_clustered_table_write_all_null_clustering_column(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) {
    let (_temp_dir, table_path, engine) = test_table_setup_mt().unwrap();
    let schema = schema_ref! {
        nullable "category": STRING,
        nullable "region_id": INTEGER,
    };

    // Create table clustered on "category" and "region_id"
    let create_result = create_table(&table_path, schema, "Test/1.0", true)
        .with_data_layout(DataLayout::Clustered {
            columns: vec![column_name!("category"), column_name!("region_id")],
        })
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )
        .unwrap()
        .commit_in(&txn_mode, engine.as_ref())
        .unwrap();

    let snapshot = create_result
        .unwrap_committed()
        .post_commit_snapshot()
        .expect("post-commit snapshot should exist")
        .clone();

    // Write a batch where region_id is ALL nulls.
    // This should succeed -- all-null clustering columns are valid.
    let all_null_region: ArrayRef = Arc::new(Int32Array::from(vec![None, None, None]));
    let batch = generate_batch(vec![
        ("category", vec!["a", "b", "c"].into_arrow_array()),
        ("region_id", all_null_region),
    ])
    .unwrap();

    let snapshot = txn_mode
        .write_batch_to_table(&snapshot, engine.as_ref(), batch, HashMap::new())
        .await
        .unwrap();
    assert_eq!(snapshot.version(), 1);

    // Verify data is readable
    let scan = snapshot.clone().scan_builder().build().unwrap();
    let batches = read_scan(&scan, engine.clone()).unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);

    // Verify stats: region_id should have nullCount=3. The JSON serializer omits null
    // fields (matching Spark's ignoreNullFields), so minValues/maxValues should not
    // contain region_id in the serialized JSON stats.
    let add_infos = read_add_infos(&snapshot, engine.as_ref()).unwrap();
    assert_eq!(add_infos.len(), 1);
    let stats = add_infos[0].stats.as_ref().expect("should have stats");
    assert_eq!(stats[NUM_RECORDS], 3);
    assert_eq!(stats[NULL_COUNT]["region_id"], 3);
    assert!(
        stats[MIN_VALUES].get("region_id").is_none(),
        "JSON minValues should omit region_id when all values are null"
    );
    assert!(
        stats[MAX_VALUES].get("region_id").is_none(),
        "JSON maxValues should omit region_id when all values are null"
    );
}
