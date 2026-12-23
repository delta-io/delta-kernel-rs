//! Integration tests for snapshot loading with empty (0-byte) log files.
//!
//! Snapshot hints can retain empty compactions for replay. Storage discovery skips empty
//! compactions and checkpoints. Empty commits contribute no actions, and empty CRC files do not
//! prevent snapshot loading.

use std::sync::Arc;

use delta_kernel::arrow::util::pretty::pretty_format_batches;
use delta_kernel::engine::CountingEngine;
use delta_kernel::object_store::ObjectStoreExt as _;
use delta_kernel::schema::{SchemaRef, schema_ref};
use delta_kernel::snapshot::{PublicationWatermark, SnapshotHint, SnapshotHintFreshness};
use delta_kernel::{FileMeta, LogPath, Snapshot};
use rstest::rstest;
use test_utils::log_compaction::write_compaction_from_commits;
use test_utils::rstest_reuse::apply;
use test_utils::table_builder::{LogState, TestTableBuilder};
use test_utils::{
    TransactionTestHelper, add_commit, compacted_log_path_for_versions, delta_path_for_version,
    read_scan, test_all_txn_modes,
};

fn simple_schema() -> SchemaRef {
    schema_ref! { nullable "id": INTEGER }
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn snapshot_loads_with_zero_byte_compaction(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(2))
        .with_schema(simple_schema())
        .with_data(1, 1)
        .build_in(&helper)?;

    table
        .store()
        .put(
            &compacted_log_path_for_versions(0, 2, "json"),
            bytes::Bytes::new().into(),
        )
        .await?;

    let engine = table.engine();
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(snapshot.version(), 2);

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::empty_noop_compaction(true)]
#[case::nonempty_compaction_reported_as_zero(false)]
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_hint_replays_zero_size_compaction_without_listing(
    helper: impl TransactionTestHelper,
    #[case] no_op: bool,
    #[values(false, true)] omit_originals: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a checkpoint with rows and a compacted suffix containing only commitInfo or adds.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(4).with_checkpoint_at([1]))
        .with_schema(simple_schema())
        .with_data(1, 2)
        .build_in(&helper)?;
    if no_op {
        for version in 2..=3 {
            add_commit(
                table.table_root(),
                table.store().as_ref(),
                version,
                r#"{"commitInfo":{"operation":"TEST NO OP"}}"#.into(),
            )
            .await?;
        }
    }
    let engine = Arc::new(table.engine());
    let reference = Snapshot::builder_for(table.table_root())
        .at_version(3)
        .build(engine.as_ref())?;
    let reference_hint = reference.to_snapshot_hint()?;
    let expected = read_scan(&reference.scan_builder().build()?, engine.clone())?;
    let expected_display = pretty_format_batches(&expected)?.to_string();
    let mut expected_lines = expected_display.lines().collect::<Vec<_>>();
    sort_lines!(expected_lines);
    let compaction =
        write_compaction_from_commits(table.table_root(), table.store().as_ref(), 2, 3).await?;
    let compaction_path = compacted_log_path_for_versions(2, 3, "json");
    let compaction_meta = table.store().head(&compaction_path).await?;
    assert_eq!(compaction_meta.size == 0, no_op);
    let paths = reference_hint
        .log_segment_files()
        .checkpoint_parts
        .iter()
        .map(|file| LogPath::try_new(file.location.clone()))
        .chain(std::iter::once(LogPath::try_new(FileMeta {
            location: compaction,
            last_modified: 0,
            size: 0,
        })))
        .collect::<Result<Vec<_>, _>>()?;
    let hint = SnapshotHint::try_new(
        table.table_root(),
        3,
        PublicationWatermark::PublishedThrough(3),
        paths,
        reference_hint.protocol().clone(),
        reference_hint.metadata().clone(),
        reference_hint.last_checkpoint_hint().cloned(),
        None,
        SnapshotHintFreshness::Unverified,
        reference_hint.checkpoint_type(),
    )?;
    if omit_originals {
        for version in 0..=3 {
            let path = delta_path_for_version(version, "json");
            table.store().delete(&path).await?;
            assert!(table.store().head(&path).await.is_err());
        }
    }

    // WHEN: the exact hinted snapshot is built without I/O, then its real Parquet rows are read.
    let counting = Arc::new(CountingEngine::new(engine));
    let snapshot = Snapshot::builder_for(table.table_root())
        .with_snapshot_hint(hint)
        .build(counting.as_ref())?;
    counting.assert_no_io();
    let actual = read_scan(&snapshot.clone().scan_builder().build()?, counting.clone())?;

    // THEN: empty JSON is a no-op, missing originals are unnecessary, and later rows stay excluded.
    assert_eq!(snapshot.version(), 3);
    assert_eq!(
        actual.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        if no_op { 2 } else { 6 }
    );
    assert_batches_sorted_eq!(expected_lines, &actual);
    assert_eq!(counting.storage.op_count(), 0);
    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn snapshot_loads_with_zero_byte_commit(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_schema(simple_schema())
        .with_data(1, 1)
        .build_in(&helper)?;

    table
        .store()
        .put(
            &delta_path_for_version(1, "json"),
            bytes::Bytes::new().into(),
        )
        .await?;

    let engine = table.engine();
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(snapshot.version(), 1);

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn snapshot_loads_with_zero_byte_checkpoint(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(2))
        .with_schema(simple_schema())
        .with_data(1, 1)
        .build_in(&helper)?;

    table
        .store()
        .put(
            &delta_path_for_version(2, "checkpoint.parquet"),
            bytes::Bytes::new().into(),
        )
        .await?;

    let engine = table.engine();
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(snapshot.version(), 2);

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn snapshot_loads_with_zero_byte_crc(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_schema(simple_schema())
        .with_data(1, 1)
        .build_in(&helper)?;

    table
        .store()
        .put(
            &delta_path_for_version(1, "crc"),
            bytes::Bytes::new().into(),
        )
        .await?;

    let engine = table.engine();
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(snapshot.version(), 1);

    Ok(())
}
