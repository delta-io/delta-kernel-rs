//! Integration tests for table maintenance operations (checkpoint, checksum).

use std::sync::Arc;
use std::time::{Duration, Instant};

use delta_kernel::Snapshot;
use delta_kernel::checkpoint::{CheckpointOutcome, CheckpointResult, V2CheckpointOptions};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::metrics::{ChecksumWriteResolutionMode, MetricEvent};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::schema::schema_ref;
use delta_kernel::snapshot::ChecksumWriteResult;
use delta_kernel::transaction::create_table::create_table;
use rstest::rstest;
use serde_json::json;
use test_utils::rstest_reuse::apply;
use test_utils::{
    CapturingReporter, TransactionTestHelper, add_commit, assert_result_error_with_message,
    install_thread_local_metrics_reporter, test_all_txn_modes, test_table_setup_mt,
};
use url::Url;

#[apply(test_all_txn_modes)]
#[case::v1_checkpoint(false)]
#[case::v2_checkpoint(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_checkpoint_and_checksum_return_updated_snapshots(
    helper: impl TransactionTestHelper,
    #[case] v2_checkpoint: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    // ===== GIVEN =====
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let schema = schema_ref! { nullable "id": INTEGER };
    let mut builder = create_table(&table_path, schema, "test_engine", true);
    if v2_checkpoint {
        builder = builder.with_table_properties([("delta.checkpointPolicy", "v2")]);
    }
    let txn = helper.build_txn(builder, engine.as_ref())?;
    let committed = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();
    let snapshot = committed.post_commit_snapshot().unwrap();

    // Precondition: no checkpoint, no CRC
    let seg = snapshot.log_segment();
    assert!(seg.listed.checkpoint_parts.is_empty());
    assert!(seg.checkpoint_version.is_none());
    assert!(seg.listed.latest_crc_file.is_none());

    // ===== WHEN: we checkpoint =====
    let snapshot_w_ckpt = snapshot
        .checkpoint(engine.as_ref(), &Default::default())?
        .snapshot;
    let seg = snapshot_w_ckpt.log_segment();

    // ===== THEN =====
    // Checkpoint version and parts are set
    assert_eq!(seg.checkpoint_version, Some(snapshot.version()));
    assert_eq!(seg.listed.checkpoint_parts.len(), 1);
    assert_eq!(seg.listed.checkpoint_parts[0].version, snapshot.version());

    // Commits and compactions subsumed by the checkpoint are cleared
    assert!(seg.listed.ascending_commit_files.is_empty());
    assert!(seg.listed.ascending_compaction_files.is_empty());

    // ===== WHEN: we write checksum =====
    let (crc_result, snapshot_w_both) = snapshot_w_ckpt.write_checksum(engine.as_ref())?;
    let seg = snapshot_w_both.log_segment();

    // ===== THEN =====
    // CRC file is recorded at the correct version
    assert_eq!(crc_result, ChecksumWriteResult::Written);
    let crc_file = seg
        .listed
        .latest_crc_file
        .as_ref()
        .expect("snapshot should have latest_crc_file set");
    assert_eq!(crc_file.version, snapshot.version());

    // The checkpoint is still present after the CRC write
    assert_eq!(seg.checkpoint_version, Some(snapshot.version()));

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::v1_checkpoint(false)]
#[case::v2_checkpoint(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_checkpoint_already_exists(
    helper: impl TransactionTestHelper,
    #[case] v2_checkpoint: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let schema = schema_ref! { nullable "id": INTEGER };
    let mut builder = create_table(&table_path, schema, "test_engine", true);
    if v2_checkpoint {
        builder = builder.with_table_properties([("delta.checkpointPolicy", "v2")]);
    }
    let txn = helper.build_txn(builder, engine.as_ref())?;
    let committed = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();
    let snapshot = committed.post_commit_snapshot().unwrap();

    // First checkpoint writes successfully
    let CheckpointResult {
        outcome: result,
        snapshot: snapshot_w_ckpt,
        ..
    } = snapshot.checkpoint(engine.as_ref(), &Default::default())?;
    assert_eq!(result, CheckpointOutcome::Written);

    // Calling checkpoint again on the returned snapshot detects the existing checkpoint
    let CheckpointResult {
        outcome: result,
        snapshot: unchanged,
        ..
    } = snapshot_w_ckpt.checkpoint(engine.as_ref(), &Default::default())?;
    assert_eq!(result, CheckpointOutcome::AlreadyExists);
    assert_eq!(unchanged.version(), snapshot_w_ckpt.version());

    // A fresh snapshot loaded from storage also returns AlreadyExists
    let fresh = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(
        fresh.log_segment().checkpoint_version,
        Some(snapshot.version())
    );
    let result = fresh
        .checkpoint(engine.as_ref(), &Default::default())?
        .outcome;
    assert_eq!(result, CheckpointOutcome::AlreadyExists);

    Ok(())
}

#[rstest]
#[case::unknown_writer_only_no_spec(&[], &["futureFeature"], None)]
#[case::unknown_writer_only_v1(&[], &["futureFeature"], Some(V2CheckpointOptions::default()))]
#[case::unknown_writer_only_v2(
    &["v2Checkpoint"],
    &["v2Checkpoint", "futureFeature"],
    Some(V2CheckpointOptions::default())
)]
#[case::unknown_writer_only_v2_sidecar(
    &["v2Checkpoint"],
    &["v2Checkpoint", "futureFeature"],
    Some(V2CheckpointOptions::with_sidecars(None))
)]
#[case::mixed_writer_only_no_spec(
    &["deletionVectors"],
    &["deletionVectors", "futureFeature"],
    None
)]
#[case::mixed_writer_only_v1(
    &["deletionVectors"],
    &["deletionVectors", "futureFeature"],
    Some(V2CheckpointOptions::default())
)]
#[case::mixed_writer_only_v2(
    &["deletionVectors", "v2Checkpoint"],
    &["deletionVectors", "v2Checkpoint", "futureFeature"],
    Some(V2CheckpointOptions::default())
)]
#[case::mixed_writer_only_v2_sidecar(
    &["deletionVectors", "v2Checkpoint"],
    &["deletionVectors", "v2Checkpoint", "futureFeature"],
    Some(V2CheckpointOptions::with_sidecars(None))
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_crc_writes_reject_unsupported_table_features(
    #[case] reader_features: &[&str],
    #[case] writer_features: &[&str],
    #[case] checkpoint_spec: Option<V2CheckpointOptions>,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = Url::from_directory_path(&table_path).unwrap();
    let store = LocalFileSystem::new();
    let schema_string = json!({
        "type": "struct",
        "fields": [{
            "name": "id",
            "type": "integer",
            "nullable": true,
            "metadata": {},
        }],
    })
    .to_string();
    let commit = [
        json!({
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": reader_features,
                "writerFeatures": writer_features,
            }
        }),
        json!({
            "metaData": {
                "id": "maintenance-feature-validation",
                "format": { "provider": "parquet", "options": {} },
                "schemaString": schema_string,
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 1_700_000_000_000i64,
            }
        }),
    ]
    .map(|action| action.to_string())
    .join("\n");
    add_commit(table_url.as_str(), &store, 0, commit).await?;

    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let checkpoint_result = snapshot
        .checkpoint(
            engine.as_ref(),
            &delta_kernel::checkpoint::CheckpointSpec::UseCheckpointPolicy(
                checkpoint_spec.unwrap_or_default(),
            ),
        )
        .map(|_| ());
    assert_result_error_with_message(checkpoint_result, "futureFeature");

    let initial_event_count = reporter.events().len();
    let start = Instant::now();
    let checksum_result = snapshot.write_checksum(engine.as_ref()).map(|_| ());
    let elapsed = start.elapsed();
    assert_result_error_with_message(checksum_result, "futureFeature");

    let events: Vec<_> = reporter
        .events()
        .into_iter()
        .skip(initial_event_count)
        .collect();
    let [MetricEvent::ChecksumWriteFailure(event)] = events.as_slice() else {
        panic!("expected one ChecksumWriteFailure event");
    };
    assert_eq!(
        event.resolution_mode,
        ChecksumWriteResolutionMode::NotAttempted
    );
    assert!(event.duration > Duration::ZERO);
    assert!(event.duration <= elapsed);

    Ok(())
}
