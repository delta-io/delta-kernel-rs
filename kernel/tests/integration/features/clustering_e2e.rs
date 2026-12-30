//! End-to-end integration tests for clustered tables.
//!
//! These tests exercise the full lifecycle: create table with clustering columns,
//! write data, commit, checkpoint, and verify the data and clustering metadata
//! are preserved throughout.

use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT, NUM_RECORDS};
use delta_kernel::arrow::array::{ArrayRef, BooleanArray, Int32Array, new_null_array};
use delta_kernel::checkpoint::CheckpointSpec;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::expressions::column_name;
use delta_kernel::schema::{DataType, StructField, schema_ref};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::{Error, KernelError};
use rstest::rstest;
use serde_json::json;
use test_utils::rstest_reuse::apply;
use test_utils::{
    IntoArray, TransactionTestHelper, generate_batch, read_add_infos, read_scan,
    test_all_txn_modes, test_table_setup_mt, write_batch_to_table,
};

use crate::common::write_utils::rewrite_commit;

/// Full lifecycle: create a clustered table, write data, verify stats include clustering columns,
/// checkpoint, and verify clustering metadata and data survive. When `use_fresh_snapshot` is true,
/// the write happens via a fresh snapshot (simulating a separate session that did not create the
/// table).
#[apply(test_all_txn_modes)]
#[case::post_commit_snapshot(false)]
#[case::fresh_snapshot(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_clustered_table_write_and_checkpoint(
    helper: impl TransactionTestHelper,
    #[case] use_fresh_snapshot: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "name": STRING,
        nullable "city": STRING,
    };
    let expected_clustering = vec![column_name!("id"), column_name!("city")];

    // Create table clustered on "id" and "city"
    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true).with_data_layout(
            DataLayout::Clustered {
                columns: expected_clustering.clone(),
            },
        ),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = if use_fresh_snapshot {
        // Open a fresh snapshot (as if a different process is writing)
        let table_url = delta_kernel::try_parse_uri(&table_path)?;
        let fresh = Snapshot::builder_for(table_url).build(engine.as_ref())?;
        assert_eq!(post.table_configuration(), fresh.table_configuration());
        fresh
    } else {
        post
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
    let snapshot =
        write_batch_to_table(&helper, &snapshot, engine.as_ref(), batch, HashMap::new()).await?;
    assert_eq!(snapshot.version(), 1);

    // Second write: 2 more rows
    let batch = generate_batch(vec![
        ("id", vec![4, 5].into_arrow_array()),
        ("name", vec!["dave", "eve"].into_arrow_array()),
        ("city", vec!["austin", "portland"].into_arrow_array()),
    ])?;
    let snapshot =
        write_batch_to_table(&helper, &snapshot, engine.as_ref(), batch, HashMap::new()).await?;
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
    snapshot.checkpoint(engine.as_ref(), &CheckpointSpec::default())?;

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

#[apply(test_all_txn_modes)]
#[case::integer(
    DataType::INTEGER,
    Arc::new(Int32Array::from(vec![None, Some(1), None])),
    false /* rejects_non_null */
)]
#[case::boolean(
    DataType::BOOLEAN,
    Arc::new(BooleanArray::from(vec![None, Some(true), None])),
    true /* rejects_non_null */
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clustered_table_validates_all_null_and_non_null_column_stats(
    helper: impl TransactionTestHelper,
    #[case] clustering_type: DataType,
    #[case] non_null_values: ArrayRef,
    #[case] rejects_non_null: bool,
) {
    // GIVEN: a table clustered on a string and a column that may lack min/max statistics.
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt().unwrap();
    let schema = schema_ref! {
        nullable "category": STRING,
        (StructField::nullable("region_id", clustering_type.clone())),
    };

    let txn = helper
        .build_txn(
            create_table(&table_path, schema, "Test/1.0", true).with_data_layout(
                DataLayout::Clustered {
                    columns: if clustering_type == DataType::BOOLEAN {
                        vec![column_name!("category")]
                    } else {
                        vec![column_name!("category"), column_name!("region_id")]
                    },
                },
            ),
            engine.as_ref(),
        )
        .unwrap();
    let snapshot = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)
        .unwrap()
        .unwrap_post_commit_snapshot();
    let snapshot = if clustering_type == DataType::BOOLEAN {
        // Kernel rejects BOOLEAN clustering at creation, so model external table metadata.
        rewrite_commit(&table_path, 0 /* version */, |action| {
            if let Some(domain) = action.get_mut("domainMetadata")
                && domain["domain"] == "delta.clustering"
            {
                domain["configuration"] = serde_json::to_string(&json!({
                    "clusteringColumns": [["category"], ["region_id"]]
                }))?
                .into();
            }
            Ok(())
        })
        .unwrap();
        Snapshot::builder_for(&table_path)
            .build(engine.as_ref())
            .unwrap()
    } else {
        snapshot
    };

    // WHEN: the writer generates statistics and commits an all-null clustering column.
    let all_null_region = new_null_array(
        &(&clustering_type).try_into_arrow().unwrap(),
        3, /* num_rows */
    );
    let batch = generate_batch(vec![
        ("category", vec!["a", "b", "c"].into_arrow_array()),
        ("region_id", all_null_region),
    ])
    .unwrap();

    let snapshot = write_batch_to_table(&helper, &snapshot, engine.as_ref(), batch, HashMap::new())
        .await
        .unwrap();
    // THEN: the commit succeeds and the all-null column is readable without min/max statistics.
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

    // WHEN: a second write includes a non-null value in the same clustering column.
    let batch = generate_batch(vec![
        ("category", vec!["d", "e", "f"].into_arrow_array()),
        ("region_id", non_null_values),
    ])
    .unwrap();
    let result =
        write_batch_to_table(&helper, &snapshot, engine.as_ref(), batch, HashMap::new()).await;

    // THEN: types without min/max statistics fail validation before publishing the commit.
    if rejects_non_null {
        let error = result.unwrap_err();
        let Error::Kernel(source) = &error else {
            panic!("expected Kernel error, got {error}");
        };
        let message = match source.without_backtrace() {
            KernelError::InvalidTransactionState(message) if helper.uses_relations() => message,
            KernelError::StatsValidation(message) if !helper.uses_relations() => message,
            _ => panic!("expected clustering-statistics validation error, got {error}"),
        };
        assert!(message.contains("minValues"), "{error}");
        assert!(message.contains("region_id"), "{error}");
        assert_eq!(
            Snapshot::builder_for(&table_path)
                .build(engine.as_ref())
                .unwrap()
                .version(),
            1
        );
    } else {
        assert_eq!(result.unwrap().version(), 2);
    }
}
