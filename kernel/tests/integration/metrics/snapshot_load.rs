//! Metrics tests for snapshot loading and on-demand snapshot APIs.
//!
//! These tests build tables in known states and check the metric events and counters a connector
//! observes.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

#[cfg(feature = "internal-api")]
use delta_kernel::LogPath;
use delta_kernel::arrow::array::Int32Array;
use delta_kernel::committer::FileSystemCommitter;
#[cfg(feature = "internal-api")]
use delta_kernel::crc::Crc;
use delta_kernel::metrics::{
    CheckpointHintOutcome, LastCheckpointReadOutcome, MetricEvent, SnapshotLoadType,
};
use delta_kernel::object_store::ObjectStoreExt;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::object_store::path::Path;
use delta_kernel::snapshot::IncrementalReplay;
#[cfg(feature = "internal-api")]
use delta_kernel::snapshot::{PublicationWatermark, SnapshotHint, SnapshotHintFreshness};
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::{KernelError, KernelResult, Snapshot};
use rstest::rstest;
use serde_json::json;
use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
use test_utils::rstest_reuse::apply;
#[cfg(feature = "internal-api")]
use test_utils::table_builder::{FeatureSet, LastCheckpointHintState};
use test_utils::{
    CapturingReporter, CountingReporter, SnapshotCompletionStatus, TransactionTestHelper,
    delta_path_for_version, insert_data, insert_data_and_load,
    install_thread_local_metrics_reporter, test_all_txn_modes, test_table_setup,
    test_table_setup_mt,
};
use url::Url;

use super::{LogState, TestTableBuilder, insert_rows, measuring_engine, simple_schema};

/// A hint can parse successfully even when the build uses another checkpoint or recovery fails.
#[apply(test_all_txn_modes)]
#[case::matching(3, None, &[3], None, Some(4), CheckpointHintOutcome::UsedHint)]
#[case::newer(1, None, &[1, 3], None, Some(4), CheckpointHintOutcome::UsedNewerCheckpoint)]
#[case::different_instance(3, Some(2), &[3], None, Some(4), CheckpointHintOutcome::UsedDifferentCheckpoint)]
#[case::older_checkpoint(3, None, &[1], None, Some(4), CheckpointHintOutcome::Recovered)]
#[case::missing_commit(3, None, &[1], Some(2), Some(4), CheckpointHintOutcome::RecoveryFailed)]
#[case::hint_ahead_of_latest(7, None, &[], None, None, CheckpointHintOutcome::RecoveryFailed)]
#[case::target_before_hint(3, None, &[3], None, Some(2), CheckpointHintOutcome::NotEvaluated)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_reports_how_it_used_a_readable_checkpoint_hint(
    helper: impl TransactionTestHelper,
    #[case] hinted_version: u64,
    #[case] hinted_parts: Option<u32>,
    #[case] checkpoints: &[u64],
    #[case] missing_commit: Option<u64>,
    #[case] target: Option<u64>,
    #[case] expected: CheckpointHintOutcome,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: The hint parses even when its checkpoint differs from the files in storage.
    let table = TestTableBuilder::new()
        .with_log_state(
            LogState::with_latest_version(5).with_checkpoint_at(checkpoints.iter().copied()),
        )
        .build_in(&helper)?;
    let mut hint = json!({"version": hinted_version, "size": 1});
    if let Some(parts) = hinted_parts {
        hint["parts"] = parts.into();
    }
    table
        .store()
        .put(
            &Path::from("_delta_log/_last_checkpoint"),
            hint.to_string().into(),
        )
        .await?;
    if let Some(missing) = missing_commit {
        table
            .store()
            .delete(&delta_path_for_version(missing, "json"))
            .await?;
    }

    // WHEN: A snapshot build reads the hint and tries to reach its target.
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let builder = Snapshot::builder_for(table.table_root());
    let snapshot = match target {
        Some(version) => builder.at_version(version),
        None => builder,
    }
    .build(&table.engine());

    // THEN: The file read succeeds in every case. Only the build event reports the selection or
    // recovery.
    let success = expected != CheckpointHintOutcome::RecoveryFailed;
    assert_eq!(snapshot.is_ok(), success, "{snapshot:?}");
    let events = reporter.events();
    let reads: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            MetricEvent::LastCheckpointReadCompleted(e) => Some(e.outcome),
            _ => None,
        })
        .collect();
    assert_eq!(reads, [LastCheckpointReadOutcome::Success]);
    let builds: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            MetricEvent::SnapshotBuildSuccess(e) => Some((true, e.checkpoint_hint_outcome)),
            MetricEvent::SnapshotBuildFailure(e) => Some((false, e.checkpoint_hint_outcome)),
            _ => None,
        })
        .collect();
    assert_eq!(builds, [(success, expected)]);
    Ok(())
}

/// A reader without manifest support reports the hint as invalid and can still build the snapshot.
#[cfg(not(feature = "adaptive-metadata-in-dev"))]
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_ignores_unsupported_manifest_hint(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: The manifest and a classic checkpoint have the same version.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(4).with_checkpoint_at([3]))
        .build_in(&helper)?;
    let hint = json!({"version": 3, "size": 1, "checkpointType": "AdaptiveMetadataTree",
                      "amtCheckpoint": {"manifestCommitVersion": 3}});
    table
        .store()
        .put(
            &Path::from("_delta_log/_last_checkpoint"),
            hint.to_string().into(),
        )
        .await?;

    // WHEN: A reader without manifest support builds the latest snapshot.
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&table.engine())?;

    // THEN: Ordinary discovery succeeds independently of the unsupported hint.
    assert_eq!(snapshot.version(), 4);
    let events = reporter.events();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, MetricEvent::LastCheckpointReadCompleted(e)
        if e.outcome == LastCheckpointReadOutcome::Invalid))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, MetricEvent::SnapshotBuildSuccess(e)
        if e.checkpoint_hint_outcome == CheckpointHintOutcome::NotEvaluated))
    );
    Ok(())
}

fn assert_full_snapshot_completed(reporter: &CountingReporter) {
    assert_eq!(
        reporter
            .snapshot_completion_count(SnapshotCompletionStatus::Success, SnapshotLoadType::Full,),
        1
    );
}

#[cfg(feature = "internal-api")]
#[apply(test_all_txn_modes)]
fn external_snapshot_hint_api_builds_without_storage_io(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_data(1, 1)
        .build_in(&helper)?;
    let (engine, reporter, _guard) = measuring_engine(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let log_paths = snapshot
        .log_segment()
        .listed
        .ascending_commit_files
        .iter()
        .map(|path| LogPath::try_new(path.location.clone()))
        .collect::<KernelResult<Vec<_>>>()?;
    let hint = SnapshotHint::try_new(
        table.table_root(),
        snapshot.version(),
        PublicationWatermark::InferFromLogPaths,
        log_paths,
        snapshot.table_configuration().protocol().clone(),
        snapshot.table_configuration().metadata().clone(),
        snapshot.log_segment().checkpoint_hint().cloned(),
        snapshot.crc_at_version().cloned(),
        SnapshotHintFreshness::Latest,
        None,
    )?;
    reporter.reset();

    let hinted = Snapshot::builder_for(table.table_root())
        .with_snapshot_hint(hint)
        .build(&engine)?;

    assert_eq!(hinted.version(), snapshot.version());
    assert_eq!(reporter.list_calls.get(), 0);
    assert_eq!(reporter.json_read_calls.get(), 0);
    assert_eq!(reporter.parquet_read_calls.get(), 0);
    assert_eq!(
        reporter.snapshot_completion_count(
            SnapshotCompletionStatus::Success,
            SnapshotLoadType::SnapshotHint,
        ),
        1
    );
    Ok(())
}

#[cfg(feature = "internal-api")]
#[apply(test_all_txn_modes)]
#[case::commit_only(LogState::with_latest_version(2), false, IncrementalReplay::Disabled)]
#[case::current_crc(
    LogState::with_latest_version(2).with_crc_at([2]), false, IncrementalReplay::Disabled
)]
#[case::stale_crc(
    LogState::with_latest_version(2).with_crc_at([1]), false, IncrementalReplay::Disabled
)]
#[case::advanced_crc(
    LogState::with_latest_version(2).with_crc_at([1]), false, IncrementalReplay::Unlimited
)]
#[case::v1_checkpoint(
    LogState::with_latest_version(2).with_checkpoint_at([1]), false, IncrementalReplay::Disabled
)]
#[case::v2_checkpoint(
    LogState::with_latest_version(2).with_checkpoint_at([1]), true, IncrementalReplay::Disabled
)]
#[case::missing_checkpoint_hint(
    LogState::with_latest_version(2)
        .with_checkpoint_at([1])
        .with_last_checkpoint_hint(LastCheckpointHintState::Missing),
    false, IncrementalReplay::Disabled
)]
fn snapshot_to_hint_round_trip_without_storage_io(
    helper: impl TransactionTestHelper,
    #[case] log_state: LogState,
    #[case] v2_checkpoint: bool,
    #[case] replay: IncrementalReplay,
    #[values(false, true)] historical: bool,
) -> delta_kernel::Result<()> {
    let features = if v2_checkpoint {
        FeatureSet::new().v2_checkpoint()
    } else {
        FeatureSet::new()
    };
    let table = TestTableBuilder::new()
        .with_log_state(log_state)
        .with_features(features)
        .with_data(1, 1)
        .build_in(&helper)?;
    let (engine, reporter, _guard) = measuring_engine(table.store().clone());
    let mut builder = Snapshot::builder_for(table.table_root()).with_incremental_crc_replay(replay);
    if historical {
        builder = builder.at_version(1);
    }
    let snapshot = builder.build(&engine)?;
    reporter.reset();

    let hint = snapshot.to_snapshot_hint()?;
    let rebuilt = Snapshot::builder_for(table.table_root())
        .with_snapshot_hint(hint)
        .build(&engine)?;

    assert_eq!(rebuilt.version(), snapshot.version());
    assert_eq!(rebuilt.schema(), snapshot.schema());
    assert_eq!(rebuilt.log_segment().listed, snapshot.log_segment().listed);
    assert_eq!(rebuilt.crc_at_version(), snapshot.crc_at_version());
    assert_eq!(rebuilt.is_built_as_latest(), snapshot.is_built_as_latest());
    assert_eq!(reporter.list_calls.get(), 0);
    assert_eq!(reporter.storage_read_calls.get(), 0);
    assert_eq!(reporter.json_read_calls.get(), 0);
    assert_eq!(reporter.parquet_read_calls.get(), 0);
    Ok(())
}

#[cfg(feature = "internal-api")]
#[apply(test_all_txn_modes)]
fn external_snapshot_hint_accepts_parsed_advanced_crc(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(2).with_crc_at([1]))
        .with_data(1, 1)
        .build_in(&helper)?;
    let (engine, reporter, _guard) = measuring_engine(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root())
        .with_incremental_crc_replay(IncrementalReplay::Unlimited)
        .build(&engine)?;
    assert_eq!(
        snapshot
            .log_segment()
            .listed
            .latest_crc_file
            .as_ref()
            .unwrap()
            .version,
        1
    );
    let crc_bytes =
        serde_json::to_vec(snapshot.crc_at_version().unwrap()).map_err(KernelError::from)?;
    let parsed_crc = Arc::new(Crc::try_from_json_bytes(&crc_bytes, snapshot.version())?);
    let listed = &snapshot.log_segment().listed;
    let log_paths = listed
        .ascending_commit_files
        .iter()
        .chain(&listed.checkpoint_parts)
        .chain(listed.latest_crc_file.iter())
        .map(|path| LogPath::try_new(path.location.clone()))
        .collect::<KernelResult<Vec<_>>>()?;
    let hint = SnapshotHint::try_new(
        table.table_root(),
        snapshot.version(),
        PublicationWatermark::InferFromLogPaths,
        log_paths,
        snapshot.table_configuration().protocol().clone(),
        snapshot.table_configuration().metadata().clone(),
        snapshot.log_segment().checkpoint_hint().cloned(),
        Some(parsed_crc),
        SnapshotHintFreshness::Latest,
        None,
    )?;
    reporter.reset();

    let hinted = Snapshot::builder_for(table.table_root())
        .with_snapshot_hint(hint)
        .build(&engine)?;

    assert_eq!(hinted.crc_at_version().unwrap().version, hinted.version());
    assert_eq!(reporter.list_calls.get(), 0);
    assert_eq!(reporter.json_read_calls.get(), 0);
    assert_eq!(reporter.parquet_read_calls.get(), 0);
    Ok(())
}

#[apply(test_all_txn_modes)]
fn incremental_snapshot_build_emits_incremental_completion(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_data(1, 1)
        .build_in(&helper)?;
    let (engine, reporter, _guard) = measuring_engine(table.store().clone());
    let base = Snapshot::builder_for(table.table_root())
        .at_version(0)
        .build(&engine)?;
    reporter.reset();

    let snapshot = Snapshot::builder_from(base).build(&engine)?;

    assert_eq!(snapshot.version(), 1);
    assert_eq!(
        reporter.snapshot_completion_count(
            SnapshotCompletionStatus::Success,
            SnapshotLoadType::Incremental,
        ),
        1
    );
    Ok(())
}

// ============================================================================
// Scenario 1: delta-only (2 commits, no checkpoint, no compaction)
// ============================================================================

/// A snapshot built from two JSON commits -- no checkpoint, no CRC, no compaction --
/// reports exactly the commit file count and triggers one JSON read call covering all
/// commit files.
#[apply(test_all_txn_modes)]
fn delta_only_snapshot_emits_expected_metrics(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_data(1, 1)
        .build_in(&helper)?;

    let (engine, reporter, _guard) = measuring_engine(table.store().clone());
    let _snap = Snapshot::builder_for(table.table_root()).build(&engine)?;

    assert_full_snapshot_completed(&reporter);
    assert_eq!(reporter.log_segment_loads.get(), 1);
    assert_eq!(reporter.commit_files.get(), 2);
    assert_eq!(reporter.checkpoint_files.get(), 0);
    assert_eq!(reporter.compaction_files.get(), 0);

    // Both commit files read in a single JSON call
    assert_eq!(reporter.json_read_calls.get(), 1);
    assert_eq!(reporter.json_files_read.get(), 2);
    assert_eq!(reporter.parquet_read_calls.get(), 0);

    // Exactly one listing covering exactly the 2 commit files
    assert_eq!(reporter.list_calls.get(), 1);
    assert_eq!(reporter.list_files_seen.get(), 2);

    Ok(())
}

// ============================================================================
// Scenario 2: v1 parquet checkpoint + one tail commit
// ============================================================================

/// After a v1 parquet checkpoint is written at version 1 and a further commit is added,
/// a fresh snapshot sees one checkpoint file, one tail commit, and performs a single
/// parquet read (checkpoint) plus a single JSON read (tail commit).
#[apply(test_all_txn_modes)]
fn snapshot_with_v1_checkpoint_and_tail_commit_emits_expected_metrics(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(2).with_checkpoint_at([1]))
        .with_schema(simple_schema())
        .with_data(1, 1)
        .build_in(&helper)?;

    let (measure_engine, reporter, _guard) = measuring_engine(table.store().clone());
    let _snap = Snapshot::builder_for(table.table_root()).build(&measure_engine)?;

    assert_full_snapshot_completed(&reporter);
    assert_eq!(reporter.log_segment_loads.get(), 1);
    assert_eq!(reporter.commit_files.get(), 1); // only tail commit (v2)
    assert_eq!(reporter.checkpoint_files.get(), 1);
    assert_eq!(reporter.compaction_files.get(), 0);

    // One JSON read for the tail commit; one Parquet read for the checkpoint
    assert_eq!(reporter.json_read_calls.get(), 1);
    assert_eq!(reporter.json_files_read.get(), 1);
    assert_eq!(reporter.parquet_read_calls.get(), 1);
    assert_eq!(reporter.parquet_files_read.get(), 1);
    assert!(reporter.json_bytes_read.get() > 0);
    assert!(reporter.parquet_bytes_read.get() > 0);

    Ok(())
}

// ============================================================================
// Scenario 3: v1 parquet checkpoint at latest version (no tail commits)
// ============================================================================

/// When the latest version has a checkpoint and no subsequent commits exist, the snapshot
/// has zero commit files and the JSON handler is called with an empty file list.
/// read_commit_actions always invokes read_json_files even for an empty commit cover.
#[apply(test_all_txn_modes)]
fn snapshot_at_checkpoint_tip_emits_expected_metrics(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1).with_checkpoint_at([1]))
        .with_schema(simple_schema())
        .with_data(1, 1)
        .build_in(&helper)?;

    let (measure_engine, reporter, _guard) = measuring_engine(table.store().clone());
    let _snap = Snapshot::builder_for(table.table_root()).build(&measure_engine)?;

    assert_full_snapshot_completed(&reporter);
    assert_eq!(reporter.log_segment_loads.get(), 1);
    assert_eq!(reporter.commit_files.get(), 0);
    assert_eq!(reporter.checkpoint_files.get(), 1);
    assert_eq!(reporter.compaction_files.get(), 0);

    // JSON handler is called with zero files; Parquet reads the checkpoint
    assert_eq!(reporter.json_read_calls.get(), 1);
    assert_eq!(reporter.json_files_read.get(), 0);
    assert_eq!(reporter.parquet_read_calls.get(), 1);
    assert_eq!(reporter.parquet_files_read.get(), 1);

    Ok(())
}

// ============================================================================
// Scenario 4: log compaction covering early commits + one tail commit
// ============================================================================

/// Snapshot loading reads the listed compaction in place of the commits it covers.
#[apply(test_all_txn_modes)]
#[tokio::test]
async fn snapshot_with_log_compaction_emits_expected_metrics(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(2).with_compaction_ranges([(0, 2)]))
        .with_schema(simple_schema())
        .with_data(1, 1)
        .build_in(&helper)?;
    let store = table.store().clone();
    let table_url = Url::parse(table.table_root()).unwrap();
    let setup_engine = Arc::new(DefaultEngineBuilder::new(store.clone()).build());

    // commit 3: tail commit after the compaction
    insert_rows(&helper, &table_url, &setup_engine, 3, 1).await?;

    let (engine, reporter, _guard) = measuring_engine(store);
    let _snap = Snapshot::builder_for(table.table_root()).build(&engine)?;

    assert_full_snapshot_completed(&reporter);
    assert_eq!(reporter.log_segment_loads.get(), 1);
    // ascending_commit_files contains all 4 individual .json files (0, 1, 2, 3)
    assert_eq!(reporter.commit_files.get(), 4);
    assert_eq!(reporter.checkpoint_files.get(), 0);
    assert_eq!(reporter.compaction_files.get(), 1);

    // With adaptiveMetadata support, a cover containing a compaction makes replay read the newest
    // commit on its own before the older files.
    let expected_json_read_calls = if cfg!(feature = "adaptive-metadata-in-dev") {
        2
    } else {
        1
    };
    assert_eq!(reporter.json_read_calls.get(), expected_json_read_calls);
    // Commit 3 plus the 0..=2 compaction.
    assert_eq!(reporter.json_files_read.get(), 2);
    assert_eq!(reporter.parquet_read_calls.get(), 0);

    Ok(())
}

// ============================================================================
// Scenario 5: CRC fast-path bypasses JSON replay
// ============================================================================
// TODO: migrate to TestTableBuilder when CRC LogState variants land (#2284)

/// When a CRC file exists at the target snapshot version, Protocol+Metadata are loaded
/// directly from it, skipping all JSON log replay. The JSON handler is never called.
#[tokio::test]
async fn snapshot_with_crc_at_target_version_skips_json_replay() -> delta_kernel::Result<()> {
    // The crc-full golden table has commit 0 + a CRC file at version 0.
    let path = std::fs::canonicalize(PathBuf::from("./tests/data/crc-full/"))
        .map_err(|e| delta_kernel::KernelError::generic(e.to_string()))?;
    let table_root = Url::from_directory_path(path)
        .map_err(|_| delta_kernel::KernelError::generic("invalid path"))?;

    let (engine, reporter, _guard) = measuring_engine(Arc::new(LocalFileSystem::new()));
    let _snap = Snapshot::builder_for(table_root).build(&engine)?;

    assert_full_snapshot_completed(&reporter);
    assert_eq!(reporter.log_segment_loads.get(), 1);
    assert_eq!(reporter.commit_files.get(), 1);
    assert_eq!(reporter.checkpoint_files.get(), 0);

    // CRC at target version -- P+M loaded from CRC, no JSON or Parquet reads needed
    assert_eq!(reporter.json_read_calls.get(), 0);
    assert_eq!(reporter.parquet_read_calls.get(), 0);
    // Two storage reads: (1) _last_checkpoint hint attempt (file absent for this table),
    // (2) the CRC file itself. Both go through StorageHandler::read_small_file.
    assert_eq!(reporter.storage_read_calls.get(), 2);
    // Listing sees both the commit file and the CRC file
    assert_eq!(reporter.list_calls.get(), 1);
    assert_eq!(reporter.list_files_seen.get(), 2);

    Ok(())
}

// ============================================================================
// Scenario 6: CRC older than the latest version
// ============================================================================
// TODO: migrate to TestTableBuilder when CRC LogState variants land (#2284)

/// A CRC older than the snapshot version: kernel roots Protocol & Metadata at the CRC and reads
/// only the commits above it (plus the CRC), never the first commit. Both modes:
/// - `Disabled` (default): the tail is replayed for P&M, falling back to the CRC's P&M; the stale
///   CRC is not advanced, so the snapshot stores no CRC.
/// - `Unlimited`: the same tail is reverse-replayed to advance the CRC to the target version, which
///   the snapshot stores.
///
/// Reading only the tail (not the first commit) is the regression guard: a full-log replay under
/// `Disabled` would read v0 too.
///
/// `write_checksum` needs stats from a post-commit snapshot, so this uses `create_table` ->
/// `post_commit_snapshot` -> `write_checksum` to write the CRC at v0.
#[apply(test_all_txn_modes)]
#[case::disabled(IncrementalReplay::Disabled, None)]
#[case::unlimited(IncrementalReplay::Unlimited, Some(2))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crc_at_prior_version_roots_replay_at_crc_for_both_modes(
    helper: impl TransactionTestHelper,
    #[case] mode: IncrementalReplay,
    #[case] expected_crc_version: Option<u64>,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, setup_engine) = test_table_setup_mt()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    // commit 0: create table, then write its CRC (write_checksum needs the post-commit CRC).
    let txn = helper.build_txn(
        create_table(&table_path, simple_schema(), "Test/1.0", true),
        setup_engine.as_ref(),
    )?;
    let create_committed = helper
        .commit(txn, setup_engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();
    create_committed
        .post_commit_snapshot()
        .expect("post-commit snapshot")
        .clone()
        .write_checksum(setup_engine.as_ref())?;

    // commits 1 and 2: pure Add actions, no Protocol/Metadata changes
    let mut snap = create_committed
        .post_commit_snapshot()
        .expect("post-commit snapshot")
        .clone();
    for val in [1i32, 2] {
        let (result, _) = insert_data(
            &helper,
            snap,
            &setup_engine,
            vec![Arc::new(Int32Array::from(vec![val]))],
        )
        .await?;
        let c = result.unwrap_committed();
        snap = c
            .post_commit_snapshot()
            .expect("post-commit snapshot")
            .clone();
    }

    // Measurement: build the snapshot at latest (v2); the CRC is at v0, two versions behind.
    let (measure_engine, reporter, _guard) = measuring_engine(Arc::new(LocalFileSystem::new()));
    let snap = Snapshot::builder_for(table_url)
        .with_incremental_crc_replay(mode)
        .build(&measure_engine)?;
    assert_eq!(
        snap.crc_at_version().map(|c| c.version),
        expected_crc_version
    );

    assert_full_snapshot_completed(&reporter);
    assert_eq!(reporter.log_segment_loads.get(), 1);
    assert_eq!(reporter.commit_files.get(), 3); // v0, v1, v2

    // Only the tail commits v1 and v2 (after the CRC at v0) are read, in one JSON call.
    assert_eq!(reporter.json_read_calls.get(), 1);
    assert_eq!(reporter.json_files_read.get(), 2);
    // The base CRC at v0 is read from storage.
    assert!(reporter.storage_read_calls.get() >= 1);

    Ok(())
}

// ============================================================================
// Scenario 7: checkpoint behind latest version (with multiple tail commits)
// ============================================================================

/// A checkpoint that is multiple versions behind the latest forces a longer tail replay.
/// Checkpoint at v1 plus 3 additional commits (v2, v3, v4) verifies that all tail commits
/// are read in a single JSON call and both byte counters are non-zero. The specific counts
/// here reflect this table's setup: checkpoint at v1, three tail commits.
#[apply(test_all_txn_modes)]
fn checkpoint_with_multiple_tail_commits_emits_expected_metrics(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(4).with_checkpoint_at([1]))
        .with_schema(simple_schema())
        .with_data(1, 1)
        .build_in(&helper)?;

    let (measure_engine, reporter, _guard) = measuring_engine(table.store().clone());
    let _snap = Snapshot::builder_for(table.table_root()).build(&measure_engine)?;

    assert_full_snapshot_completed(&reporter);
    assert_eq!(reporter.log_segment_loads.get(), 1);
    // Checkpoint at v1 -- listing starts from v2; tail is v2, v3, v4
    assert_eq!(reporter.commit_files.get(), 3);
    assert_eq!(reporter.checkpoint_files.get(), 1);
    // All 3 tail commits read in a single JSON call; checkpoint in a single Parquet call
    assert_eq!(reporter.json_read_calls.get(), 1);
    assert_eq!(reporter.json_files_read.get(), 3);
    assert_eq!(reporter.parquet_read_calls.get(), 1);
    assert!(reporter.json_bytes_read.get() > 0);
    assert!(reporter.parquet_bytes_read.get() > 0);

    Ok(())
}

// ============================================================================
// Scenario 8: on-demand domain metadata query incurs additional log replay
// ============================================================================

/// `snapshot.reader().get_domain_metadata()` always performs a full log replay when no CRC is
/// present at the target version. Calling it after a snapshot is already built generates
/// a second round of JSON reads, demonstrating that on-demand metadata queries carry
/// their own I/O cost.
///
/// The specific count (`json_read_calls = 1`) reflects this test's table: 2 commits, no
/// checkpoint, no CRC. Tables with different log structures will produce different counts.
#[apply(test_all_txn_modes)]
fn get_domain_metadata_when_no_latest_crc_incurs_additional_log_replay(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_data(1, 1)
        .build_in(&helper)?;

    let (engine, reporter, _guard) = measuring_engine(table.store().clone());
    let snap = Snapshot::builder_for(table.table_root()).build(&engine)?;

    // Snapshot build reads both commit files in one JSON call
    assert_eq!(reporter.json_read_calls.get(), 1);

    // Reset so the domain metadata query cost is isolated
    reporter.reset();
    let _ = snap.reader().get_domain_metadata("myapp.config", &engine)?;

    assert_eq!(
        reporter.json_read_calls.get(),
        1,
        "get_domain_metadata replays the log, incurring one additional JSON read call"
    );
    assert!(reporter.json_files_read.get() > 0);

    Ok(())
}

// ============================================================================
// Scenario 9: domain metadata and set-transaction loads
// ============================================================================

// Creates a table with clustering and rowTracking enabled (two system domain metadatas), plus a
// user domain metadata and a SetTransaction.
async fn setup_table_with_dms_and_set_txns(
    helper: &impl TransactionTestHelper,
    write_crc: bool,
) -> delta_kernel::Result<(Url, tempfile::TempDir)> {
    let state = helper.new_state(None);
    let (temp_dir, table_path, engine) = test_table_setup()?;
    let table_url = delta_kernel::try_parse_uri(&table_path)?;

    let properties = HashMap::from([("delta.enableRowTracking".to_string(), "true".to_string())]);
    let txn = helper.build_txn(
        create_table(&table_path, simple_schema(), "Test/1.0", true)
            .with_table_properties(properties)
            .with_data_layout(DataLayout::clustered(["id"])),
        engine.as_ref(),
    )?;
    let snap_v0 = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let txn = helper.build_txn(
        snap_v0
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_domain_metadata("myapp.config".to_string(), "v1".to_string())
            .with_transaction_id("my-app", 1),
        engine.as_ref(),
    )?;
    let snap_v1 = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    if write_crc {
        snap_v1.write_checksum(engine.as_ref())?;
    }
    Ok((table_url, temp_dir))
}

#[apply(test_all_txn_modes)]
#[case::log_replay(false)]
#[case::crc_cache(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_transaction_loads_domain_metadata_internally(
    helper: impl TransactionTestHelper,
    #[case] with_crc: bool,
) -> delta_kernel::Result<()> {
    let (table_url, _temp_dir) = setup_table_with_dms_and_set_txns(&helper, with_crc).await?;

    let (engine, reporter, _guard) = measuring_engine(Arc::new(LocalFileSystem::new()));
    let engine = Arc::new(engine);
    let snap = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    // Isolate the transaction's internal loads from the snapshot build.
    reporter.reset();
    insert_data_and_load(
        &helper,
        snap,
        &engine,
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .await?;

    // Clustering domain (creating the transaction) + row-tracking domain (committing the append).
    assert_eq!(reporter.domain_metadata_loads.get(), 2);
    assert_eq!(
        reporter.domain_metadata_cache_hits.get(),
        2 * with_crc as u64
    );
    assert_eq!(reporter.domain_metadata_domains_returned.get(), 2);

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::log_replay(false)]
#[case::crc_cache(true)]
#[tokio::test]
async fn get_app_id_version_load_emits_loaded_metric(
    helper: impl TransactionTestHelper,
    #[case] with_crc: bool,
) -> delta_kernel::Result<()> {
    let (table_url, _temp_dir) = setup_table_with_dms_and_set_txns(&helper, with_crc).await?;

    let (engine, reporter, _guard) = measuring_engine(Arc::new(LocalFileSystem::new()));
    let snap = Snapshot::builder_for(table_url).build(&engine)?;

    // Hit on an app id with a committed transaction.
    reporter.reset();
    assert_eq!(
        snap.reader().get_app_id_version("my-app", &engine)?,
        Some(1)
    );
    assert_eq!(reporter.set_transaction_loads.get(), 1);
    assert_eq!(reporter.set_transaction_cache_hits.get(), with_crc as u64);
    assert_eq!(reporter.set_transaction_found.get(), 1);

    // Miss on an unknown app id. A Complete CRC answers the miss from cache; without a CRC it
    // falls back to log replay.
    reporter.reset();
    assert_eq!(
        snap.reader().get_app_id_version("no-such-app", &engine)?,
        None
    );
    assert_eq!(reporter.set_transaction_loads.get(), 1);
    assert_eq!(reporter.set_transaction_cache_hits.get(), with_crc as u64);
    assert_eq!(reporter.set_transaction_found.get(), 0);

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::log_replay(false)]
#[case::crc_cache(true)]
#[tokio::test]
async fn get_domain_metadata_load_emits_loaded_metric(
    helper: impl TransactionTestHelper,
    #[case] with_crc: bool,
) -> delta_kernel::Result<()> {
    let (table_url, _temp_dir) = setup_table_with_dms_and_set_txns(&helper, with_crc).await?;

    let (engine, reporter, _guard) = measuring_engine(Arc::new(LocalFileSystem::new()));
    let snap = Snapshot::builder_for(table_url).build(&engine)?;

    // Hit on the user domain.
    reporter.reset();
    assert!(
        snap.reader()
            .get_domain_metadata("myapp.config", &engine)?
            .is_some()
    );
    assert_eq!(reporter.domain_metadata_loads.get(), 1);
    assert_eq!(reporter.domain_metadata_cache_hits.get(), with_crc as u64);
    assert_eq!(reporter.domain_metadata_domains_returned.get(), 1);

    // Miss on a nonexistent domain. A Complete CRC answers the miss from cache; without a CRC it
    // falls back to log replay.
    reporter.reset();
    assert!(
        snap.reader()
            .get_domain_metadata("does.not.exist", &engine)?
            .is_none()
    );
    assert_eq!(reporter.domain_metadata_loads.get(), 1);
    assert_eq!(reporter.domain_metadata_cache_hits.get(), with_crc as u64);
    assert_eq!(reporter.domain_metadata_domains_returned.get(), 0);

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn failed_loads_emit_failure_metric(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let (table_url, _temp_dir) = setup_table_with_dms_and_set_txns(&helper, false).await?;

    let (engine, reporter, _guard) = measuring_engine(Arc::new(LocalFileSystem::new()));
    let snap = Snapshot::builder_for(table_url.clone()).build(&engine)?;

    // Remove a commit so the log has a gap and the replay-based load fails.
    let log_dir = table_url.to_file_path().unwrap().join("_delta_log");
    std::fs::remove_file(log_dir.join("00000000000000000001.json")).unwrap();

    reporter.reset();
    assert!(
        snap.reader()
            .get_domain_metadata("myapp.config", &engine)
            .is_err()
    );
    assert!(snap.reader().get_app_id_version("my-app", &engine).is_err());
    assert_eq!(reporter.domain_metadata_loads.get(), 0);
    assert_eq!(reporter.set_transaction_loads.get(), 0);
    assert_eq!(reporter.domain_metadata_load_failures.get(), 1);
    assert_eq!(reporter.set_transaction_load_failures.get(), 1);

    Ok(())
}
