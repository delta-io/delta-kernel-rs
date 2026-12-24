use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rstest::rstest;
use url::Url;

use super::snapshot_crc::SnapshotCrc;
use super::{ChecksumWriteResult, IncrementalReplay, SnapshotRef};
use crate::committer::FileSystemCommitter;
use crate::crc::{FileStatsState, SetTransactionState};
use crate::engine::DelegatingEngine;
use crate::engine::sync::SyncEngine;
use crate::metrics::{ChecksumWriteOutcome, ChecksumWriteResolutionMode, MetricEvent};
use crate::path::ParsedLogPath;
use crate::schema::{DataType, StructField, StructType};
use crate::transaction::UpdateTableOperation;
use crate::transaction::create_table::create_table;
use crate::unit_test_utils::{CapturingReporter, install_thread_local_metrics_reporter};
use crate::{
    Engine, FileMeta, FileSlice, KernelError, KernelResult, KernelResultIterator, Result, Snapshot,
    StorageHandler,
};

#[derive(Clone, Copy)]
enum CrcRoot {
    Cached,
    StaleCrc,
    VersionZero,
    Checkpoint,
}

fn create_snapshot(engine: &dyn Engine) -> Result<SnapshotRef> {
    let schema = Arc::new(StructType::try_new([StructField::nullable(
        "café",
        DataType::INTEGER,
    )])?);
    Ok(create_table("memory:///", schema, "test", true)
        .build(engine)?
        .commit(engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot())
}

fn snapshot_for_root(engine: &dyn Engine, root: CrcRoot) -> Result<SnapshotRef> {
    let snapshot = create_snapshot(engine)?;
    match root {
        CrcRoot::Cached => return Ok(snapshot),
        CrcRoot::StaleCrc => {
            let (_, base) = snapshot.write_checksum(engine)?;
            base.update_table(UpdateTableOperation::Write, "test", true)
                .build(engine)?
                .commit(engine, &FileSystemCommitter)?
                .unwrap_committed();
        }
        CrcRoot::Checkpoint => {
            snapshot.checkpoint(engine, None)?;
        }
        CrcRoot::VersionZero => {}
    }
    Snapshot::builder_for("memory:///")
        .with_incremental_crc_replay(IncrementalReplay::Disabled)
        .build(engine)
}

fn write_events(reporter: &CapturingReporter) -> Vec<MetricEvent> {
    reporter
        .events()
        .into_iter()
        .filter(|event| {
            matches!(
                event,
                MetricEvent::ChecksumWriteSuccess(_) | MetricEvent::ChecksumWriteFailure(_)
            )
        })
        .collect()
}

#[rstest]
#[case::cached(CrcRoot::Cached, ChecksumWriteResolutionMode::Cached)]
#[case::stale_crc(CrcRoot::StaleCrc, ChecksumWriteResolutionMode::Incremental)]
#[case::version_zero(CrcRoot::VersionZero, ChecksumWriteResolutionMode::Full)]
#[case::checkpoint(CrcRoot::Checkpoint, ChecksumWriteResolutionMode::Full)]
fn crc_write_reports_utf8_bytes_and_completes_while_snapshot_is_alive(
    #[case] root: CrcRoot,
    #[case] expected_mode: ChecksumWriteResolutionMode,
) -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::in_memory();
    let snapshot = snapshot_for_root(&engine, root)?;
    let initial_write_count = write_events(&reporter).len();

    let start = Instant::now();
    let (result, updated) = snapshot.write_checksum(&engine)?;
    let elapsed = start.elapsed();
    assert_eq!(result, ChecksumWriteResult::Written);

    let events = write_events(&reporter);
    assert_eq!(events.len(), initial_write_count + 1);
    let MetricEvent::ChecksumWriteSuccess(event) = &events[initial_write_count] else {
        panic!("expected ChecksumWriteSuccess");
    };
    assert_ne!(event.ctx.operation_id.as_bytes(), [0; 16]);
    assert_eq!(event.resolution_mode, expected_mode);
    assert!(!event.incremental_with_retention);
    assert!(!event.incremental_with_retention_and_base_set_transactions);
    assert!(event.duration > Duration::ZERO);
    assert!(event.duration <= elapsed);

    let path = ParsedLogPath::new_crc(updated.table_root(), updated.version())?;
    let data = engine
        .storage_handler()
        .read_small_file((path.location, None))?;
    let text = std::str::from_utf8(&data).unwrap();
    assert!(text.contains("café"));
    assert!(text.len() > text.chars().count());
    assert_eq!(
        event.outcome,
        ChecksumWriteOutcome::Written {
            bytes_written: data.len() as u64,
        }
    );
    assert!(updated.crc_at_version().is_some());
    Ok(())
}

#[derive(Clone, Copy)]
enum IncrementalCrcWritePath {
    DeferredReplay,
    FreshSnapshotReplay,
    IncrementalSnapshotReplay,
    PostCommit,
    SnapshotHint,
    Checkpoint,
}

#[rstest]
#[case::deferred(IncrementalCrcWritePath::DeferredReplay)]
#[case::fresh_snapshot(IncrementalCrcWritePath::FreshSnapshotReplay)]
#[case::incremental_snapshot(IncrementalCrcWritePath::IncrementalSnapshotReplay)]
#[case::post_commit(IncrementalCrcWritePath::PostCommit)]
#[case::snapshot_hint(IncrementalCrcWritePath::SnapshotHint)]
#[case::checkpoint(IncrementalCrcWritePath::Checkpoint)]
fn incremental_crc_write_flags_retention_and_base_transaction_field_once(
    #[case] path: IncrementalCrcWritePath,
    #[values(false, true)] retention_enabled: bool,
    #[values(None, Some(false), Some(true))] base_transactions: Option<bool>,
) -> Result<()> {
    // GIVEN: a base CRC with an absent, empty, or populated transaction field.
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::in_memory();
    let mut builder = create_table(
        "memory:///",
        Arc::new(StructType::try_new([StructField::nullable(
            "id",
            DataType::INTEGER,
        )])?),
        "test",
        true, /* is_blind_append */
    );
    if retention_enabled {
        builder = builder
            .with_table_properties([("delta.setTransactionRetentionDuration", "interval 1 hour")]);
    }
    if base_transactions == Some(true) {
        builder = builder.with_transaction_id("base-app", 0);
    }
    let mut initial = builder
        .build(&engine)?
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    if base_transactions.is_none() {
        let mut crc = initial.crc_at_version().unwrap().as_ref().clone();
        crc.set_transaction_state = SetTransactionState::Partial(HashMap::new());
        Arc::get_mut(&mut initial).unwrap().crc =
            SnapshotCrc::try_new(Some(Arc::new(crc)), 0 /* snapshot_version */, None)?;
    }
    let (_, base) = initial.write_checksum(&engine)?;
    let pending = base
        .clone()
        .update_table(
            UpdateTableOperation::Write,
            "test",
            true, /* is_blind_append */
        )
        .with_transaction_id("new-app", 1)
        .build(&engine)?
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    let snapshot = match path {
        IncrementalCrcWritePath::DeferredReplay => Snapshot::builder_for("memory:///")
            .with_incremental_crc_replay(IncrementalReplay::Disabled)
            .build(&engine)?,
        IncrementalCrcWritePath::FreshSnapshotReplay => Snapshot::builder_for("memory:///")
            .with_incremental_crc_replay(IncrementalReplay::Unlimited)
            .build(&engine)?,
        IncrementalCrcWritePath::IncrementalSnapshotReplay => Snapshot::builder_from(base)
            .with_incremental_crc_replay(IncrementalReplay::Unlimited)
            .build(&engine)?,
        IncrementalCrcWritePath::PostCommit => pending,
        IncrementalCrcWritePath::SnapshotHint => Snapshot::builder_for("memory:///")
            .with_snapshot_hint(pending.to_snapshot_hint()?)
            .build(&engine)?,
        IncrementalCrcWritePath::Checkpoint => pending.checkpoint(&engine, None)?.1,
    };

    let initial_write_count = write_events(&reporter).len();

    // WHEN: the CRC is written, then retried through both the original and returned snapshots.
    let (result, updated) = snapshot.write_checksum(&engine)?;
    assert_eq!(result, ChecksumWriteResult::Written);
    assert_eq!(
        snapshot.write_checksum(&engine)?.0,
        ChecksumWriteResult::AlreadyExists
    );
    assert_eq!(
        updated.write_checksum(&engine)?.0,
        ChecksumWriteResult::AlreadyExists
    );

    // THEN: only the first write sets the flags, and the base field determines the second flag.
    let events = write_events(&reporter);
    let events = &events[initial_write_count..];
    assert_eq!(events.len(), 3);
    for (index, event) in events.iter().enumerate() {
        let MetricEvent::ChecksumWriteSuccess(event) = event else {
            panic!("expected ChecksumWriteSuccess");
        };
        let expected = index == 0 && retention_enabled;
        assert_eq!(event.incremental_with_retention, expected);
        assert_eq!(
            event.incremental_with_retention_and_base_set_transactions,
            expected && base_transactions.is_some(),
        );
    }
    let crc_path = ParsedLogPath::new_crc(updated.table_root(), updated.version())?;
    let data = engine
        .storage_handler()
        .read_small_file((crc_path.location, None))?;
    let written: serde_json::Value = serde_json::from_slice(&data).map_err(KernelError::from)?;
    assert_eq!(
        written["setTransactions"].is_array(),
        base_transactions.is_some()
    );
    Ok(())
}

#[rstest]
#[case::creation(CrcRoot::Cached)]
#[case::version_zero(CrcRoot::VersionZero)]
#[case::checkpoint(CrcRoot::Checkpoint)]
fn crc_write_without_base_does_not_flag_retention(#[case] root: CrcRoot) -> Result<()> {
    // GIVEN: retention is configured, but no base CRC exists.
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::in_memory();
    let created = create_table(
        "memory:///",
        Arc::new(StructType::try_new([StructField::nullable(
            "id",
            DataType::INTEGER,
        )])?),
        "test",
        true, /* is_blind_append */
    )
    .with_table_properties([("delta.setTransactionRetentionDuration", "interval 1 hour")])
    .build(&engine)?
    .commit(&engine, &FileSystemCommitter)?
    .unwrap_post_commit_snapshot();
    if let CrcRoot::Checkpoint = root {
        created.checkpoint(&engine, None)?;
    }
    let snapshot = if let CrcRoot::Cached = root {
        created
    } else {
        Snapshot::builder_for("memory:///").build(&engine)?
    };

    let initial_write_count = write_events(&reporter).len();

    // WHEN: the CRC is written from creation state, a checkpoint, or commit history.
    snapshot.write_checksum(&engine)?;

    // THEN: configured retention alone does not establish an incremental CRC write.
    let events = write_events(&reporter);
    let events = &events[initial_write_count..];
    let [MetricEvent::ChecksumWriteSuccess(event)] = events else {
        panic!("expected one ChecksumWriteSuccess");
    };
    assert!(!event.incremental_with_retention);
    assert!(!event.incremental_with_retention_and_base_set_transactions);
    Ok(())
}

#[rstest]
#[case::deferred(IncrementalCrcWritePath::DeferredReplay)]
#[case::fresh_snapshot(IncrementalCrcWritePath::FreshSnapshotReplay)]
#[case::cached(IncrementalCrcWritePath::IncrementalSnapshotReplay)]
#[case::snapshot_hint(IncrementalCrcWritePath::SnapshotHint)]
#[case::checkpoint(IncrementalCrcWritePath::Checkpoint)]
fn incremental_crc_write_flags_retention_at_base_or_written_version(
    #[case] path: IncrementalCrcWritePath,
    #[values(false, true)] base_retention: bool,
    #[values(false, true)] target_retention: bool,
) -> Result<()> {
    // GIVEN: independently configured retention at the base and target versions.
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::in_memory();
    let mut builder = create_table(
        "memory:///",
        Arc::new(StructType::try_new([StructField::nullable(
            "id",
            DataType::INTEGER,
        )])?),
        "test",
        true, /* is_blind_append */
    );
    if base_retention {
        builder = builder
            .with_table_properties([("delta.setTransactionRetentionDuration", "interval 1 hour")]);
    }
    let initial = builder
        .build(&engine)?
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    let (_, base) = initial.write_checksum(&engine)?;
    let metadata = base.table_configuration().metadata().clone();
    let metadata = if target_retention {
        metadata
            .with_configuration_entry("delta.setTransactionRetentionDuration", "interval 1 hour")
    } else {
        metadata.with_configuration_keys_unset(["delta.setTransactionRetentionDuration"])
    };
    // The transaction builder rejects unsetting Delta properties, so simulate an external writer.
    let commit = ParsedLogPath::new_commit(base.table_root(), 1 /* version */)?;
    let commit_data = format!(
        "{}\n{}",
        serde_json::json!({"commitInfo": {"operation": "WRITE"}}),
        serde_json::json!({"metaData": metadata}),
    );
    engine.storage_handler().put(
        &commit.location,
        commit_data.into(),
        false, /* overwrite */
    )?;
    let snapshot = match path {
        IncrementalCrcWritePath::FreshSnapshotReplay => Snapshot::builder_for("memory:///")
            .with_incremental_crc_replay(IncrementalReplay::Unlimited)
            .build(&engine)?,
        _ => Snapshot::builder_from(base)
            .with_incremental_crc_replay(match path {
                IncrementalCrcWritePath::DeferredReplay => IncrementalReplay::Disabled,
                _ => IncrementalReplay::Unlimited,
            })
            .build(&engine)?,
    };
    let snapshot = match path {
        IncrementalCrcWritePath::SnapshotHint => Snapshot::builder_for("memory:///")
            .with_snapshot_hint(snapshot.to_snapshot_hint()?)
            .build(&engine)?,
        IncrementalCrcWritePath::Checkpoint => snapshot.checkpoint(&engine, None)?.1,
        _ => snapshot,
    };

    let initial_write_count = write_events(&reporter).len();

    // WHEN: the derived CRC is written with the new retention setting.
    snapshot.write_checksum(&engine)?;

    // THEN: retention at either version sets both flags, including an empty base transaction set.
    let events = write_events(&reporter);
    let events = &events[initial_write_count..];
    let [MetricEvent::ChecksumWriteSuccess(event)] = events else {
        panic!("expected one ChecksumWriteSuccess");
    };
    let expected = base_retention || target_retention;
    assert_eq!(event.incremental_with_retention, expected);
    assert_eq!(
        event.incremental_with_retention_and_base_set_transactions,
        expected
    );
    Ok(())
}

#[rstest]
#[case::early_exists(false, ChecksumWriteResolutionMode::NotAttempted)]
#[case::storage_race(true, ChecksumWriteResolutionMode::Cached)]
fn crc_write_already_exists_reports_no_bytes(
    #[case] use_original_snapshot: bool,
    #[case] expected_mode: ChecksumWriteResolutionMode,
) -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::in_memory();
    let original = create_snapshot(&engine)?;
    let (_, updated) = original.write_checksum(&engine)?;
    let snapshot = if use_original_snapshot {
        original
    } else {
        updated
    };

    let start = Instant::now();
    let (result, returned) = snapshot.write_checksum(&engine)?;
    let elapsed = start.elapsed();
    assert_eq!(result, ChecksumWriteResult::AlreadyExists);
    assert!(Arc::ptr_eq(&snapshot, &returned));

    let events = write_events(&reporter);
    assert_eq!(events.len(), 2);
    assert_ne!(
        events[0].context().operation_id,
        events[1].context().operation_id
    );
    let MetricEvent::ChecksumWriteSuccess(event) = &events[1] else {
        panic!("expected ChecksumWriteSuccess");
    };
    assert_eq!(event.outcome, ChecksumWriteOutcome::AlreadyExists);
    assert_ne!(event.ctx.operation_id.as_bytes(), [0; 16]);
    assert_eq!(event.resolution_mode, expected_mode);
    assert!(event.duration > Duration::ZERO);
    assert!(event.duration <= elapsed);
    Ok(())
}

#[rstest]
#[case::indeterminate_stats(CrcRoot::Cached, ChecksumWriteResolutionMode::Cached)]
#[case::stale_crc_read_error(CrcRoot::StaleCrc, ChecksumWriteResolutionMode::Incremental)]
#[case::version_zero_read_error(CrcRoot::VersionZero, ChecksumWriteResolutionMode::Full)]
fn crc_write_resolution_or_validation_error_retains_mode_and_duration(
    #[case] root: CrcRoot,
    #[case] expected_mode: ChecksumWriteResolutionMode,
) -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::in_memory();
    let mut snapshot = snapshot_for_root(&engine, root)?;
    if let CrcRoot::Cached = root {
        let mut crc = snapshot.crc_at_version().unwrap().as_ref().clone();
        crc.file_stats_state = FileStatsState::Indeterminate {
            unsupported_operation: None,
        };
        let version = snapshot.version();
        Arc::get_mut(&mut snapshot).unwrap().crc =
            SnapshotCrc::try_new(Some(Arc::new(crc)), version, None)?;
    } else {
        // Corrupt the required commit after loading the snapshot so resolution itself fails.
        let path = ParsedLogPath::new_commit(snapshot.table_root(), snapshot.version())?;
        engine.storage_handler().put(
            &path.location,
            Bytes::from_static(b"invalid commit JSON"),
            true,
        )?;
    }
    let initial_write_count = write_events(&reporter).len();

    let start = Instant::now();
    assert!(snapshot.write_checksum(&engine).is_err());
    let elapsed = start.elapsed();
    let events = write_events(&reporter);
    assert_eq!(events.len(), initial_write_count + 1);
    let MetricEvent::ChecksumWriteFailure(event) = &events[initial_write_count] else {
        panic!("expected ChecksumWriteFailure");
    };
    assert_ne!(event.ctx.operation_id.as_bytes(), [0; 16]);
    assert_eq!(event.resolution_mode, expected_mode);
    assert!(event.duration > Duration::ZERO);
    assert!(event.duration <= elapsed);
    Ok(())
}

#[test]
fn crc_write_snapshot_update_error_reports_failure_after_successful_put() -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::in_memory();
    let mut snapshot = create_snapshot(&engine)?;
    // Force log-segment construction to fail after the CRC reaches storage.
    Arc::get_mut(&mut snapshot).unwrap().log_segment.end_version += 1;

    assert!(snapshot.write_checksum(&engine).is_err());
    let path = ParsedLogPath::new_crc(snapshot.table_root(), snapshot.version())?;
    assert!(engine.storage_handler().head(&path.location).is_ok());
    let events = write_events(&reporter);
    assert_eq!(events.len(), 1);
    let MetricEvent::ChecksumWriteFailure(event) = &events[0] else {
        panic!("expected ChecksumWriteFailure");
    };
    assert_eq!(event.resolution_mode, ChecksumWriteResolutionMode::Cached);
    assert!(event.duration > Duration::ZERO);
    Ok(())
}

struct PutStorage {
    storage: Arc<dyn StorageHandler>,
    delay: Duration,
    fail: bool,
}

impl StorageHandler for PutStorage {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.storage.list_from(path, end)
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        self.storage.read_files(files)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.storage.copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        std::thread::sleep(self.delay);
        if self.fail {
            return Err(KernelError::generic("CRC storage write failed"));
        }
        self.storage.put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.storage.head(path)
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.storage.delete(path)
    }
}

#[rstest]
#[case::cached(CrcRoot::Cached, ChecksumWriteResolutionMode::Cached)]
#[case::stale_crc(CrcRoot::StaleCrc, ChecksumWriteResolutionMode::Incremental)]
#[case::version_zero(CrcRoot::VersionZero, ChecksumWriteResolutionMode::Full)]
#[case::checkpoint(CrcRoot::Checkpoint, ChecksumWriteResolutionMode::Full)]
fn crc_write_duration_includes_storage_even_on_error(
    #[case] root: CrcRoot,
    #[case] expected_mode: ChecksumWriteResolutionMode,
    #[values(false, true)] fail: bool,
) -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = Arc::new(SyncEngine::in_memory());
    let snapshot = snapshot_for_root(engine.as_ref(), root)?;
    let delay = Duration::from_millis(10);
    let storage = Arc::new(PutStorage {
        storage: engine.storage_handler(),
        delay,
        fail,
    });
    let engine = DelegatingEngine::new(engine).with_storage_handler(storage);
    let initial_write_count = write_events(&reporter).len();

    let result = snapshot.write_checksum(&engine);
    assert_eq!(result.is_err(), fail);
    let events = write_events(&reporter);
    assert_eq!(events.len(), initial_write_count + 1);
    let (resolution_mode, duration) = match (&events[initial_write_count], fail) {
        (MetricEvent::ChecksumWriteSuccess(event), false) => {
            assert!(matches!(
                event.outcome,
                ChecksumWriteOutcome::Written { .. }
            ));
            (event.resolution_mode, event.duration)
        }
        (MetricEvent::ChecksumWriteFailure(event), true) => (event.resolution_mode, event.duration),
        (event, _) => panic!("unexpected checksum write event: {event:?}"),
    };
    assert_eq!(resolution_mode, expected_mode);
    assert!(duration >= delay);
    Ok(())
}
