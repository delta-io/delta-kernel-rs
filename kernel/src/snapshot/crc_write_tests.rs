use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rstest::rstest;
use url::Url;

use super::snapshot_crc::SnapshotCrc;
use super::{
    ChecksumWriteResult, CrcProvenance, IncrementalReplay, SnapshotCrcProvenance, SnapshotRef,
};
use crate::committer::FileSystemCommitter;
use crate::crc::{CrcWithProvenance, FileStatsState};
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
        .build(engine, Box::new(FileSystemCommitter::new()))?
        .commit(engine)?
        .unwrap_post_commit_snapshot())
}

fn snapshot_for_root(engine: &dyn Engine, root: CrcRoot) -> Result<SnapshotRef> {
    let snapshot = create_snapshot(engine)?;
    match root {
        CrcRoot::Cached => return Ok(snapshot),
        CrcRoot::StaleCrc => {
            let (_, base) = snapshot.write_checksum(engine)?;
            base.update_table(UpdateTableOperation::Write, "test", true)
                .build(engine, Box::new(FileSystemCommitter::new()))?
                .commit(engine)?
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
#[case::cached(
    CrcRoot::Cached,
    ChecksumWriteResolutionMode::Cached,
    SnapshotCrcProvenance::Current(CrcProvenance::CreateTable { crc_version: 0, on_disk_version: None })
)]
#[case::stale_crc(
    CrcRoot::StaleCrc,
    ChecksumWriteResolutionMode::Incremental,
    SnapshotCrcProvenance::Stale(CrcProvenance::File { crc_version: 0, on_disk_version: 0 }),
)]
#[case::version_zero(
    CrcRoot::VersionZero,
    ChecksumWriteResolutionMode::Full,
    SnapshotCrcProvenance::Absent
)]
#[case::checkpoint(
    CrcRoot::Checkpoint,
    ChecksumWriteResolutionMode::Full,
    SnapshotCrcProvenance::Absent
)]
fn crc_write_reports_utf8_bytes_and_completes_while_snapshot_is_alive(
    #[case] root: CrcRoot,
    #[case] expected_mode: ChecksumWriteResolutionMode,
    #[case] expected_status: SnapshotCrcProvenance,
) -> Result<()> {
    // Given a snapshot whose CRC is cached or must be resolved from storage.
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::in_memory();
    let snapshot = snapshot_for_root(&engine, root)?;
    assert_eq!(snapshot.crc_provenance(), expected_status);
    let initial_write_count = write_events(&reporter).len();

    // When its checksum is written successfully.
    let start = Instant::now();
    let (result, updated) = snapshot.write_checksum(&engine)?;
    let elapsed = start.elapsed();
    // Then only the returned snapshot records the new checksum file.
    assert_eq!(result, ChecksumWriteResult::Written);
    let crc_version = snapshot.version();
    let on_disk_version = Some(crc_version);
    let written = match root {
        CrcRoot::Cached => CrcProvenance::CreateTable {
            crc_version,
            on_disk_version,
        },
        CrcRoot::StaleCrc => CrcProvenance::File {
            crc_version,
            on_disk_version: crc_version,
        },
        CrcRoot::VersionZero => CrcProvenance::CommitHistory {
            crc_version,
            on_disk_version,
        },
        CrcRoot::Checkpoint => CrcProvenance::Checkpoint {
            crc_version,
            on_disk_version,
        },
    };
    assert_eq!(
        updated.crc_provenance(),
        SnapshotCrcProvenance::Current(written)
    );
    assert_eq!(snapshot.crc_provenance(), expected_status);
    let fresh = Snapshot::builder_for("memory:///").build(&engine)?;
    assert_eq!(
        fresh.crc_provenance(),
        SnapshotCrcProvenance::Current(CrcProvenance::File {
            crc_version,
            on_disk_version: crc_version,
        })
    );

    if let Some(cached) = snapshot.crc_at_version() {
        assert!(Arc::ptr_eq(updated.crc_at_version().unwrap(), cached));
    }

    let events = write_events(&reporter);
    assert_eq!(events.len(), initial_write_count + 1);
    let MetricEvent::ChecksumWriteSuccess(event) = &events[initial_write_count] else {
        panic!("expected ChecksumWriteSuccess");
    };
    assert_ne!(event.ctx.operation_id.as_bytes(), [0; 16]);
    assert_eq!(event.resolution_mode, expected_mode);
    assert!(event.duration > Duration::ZERO);
    assert!(event.duration <= elapsed);

    let path = ParsedLogPath::new_crc(updated.table_root(), updated.version())?;
    let data = engine
        .storage_handler()
        .read_files(vec![(path.location, None)])?
        .next()
        .unwrap()?;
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

#[test]
fn checkpoint_crc_keeps_its_origin_after_write_and_replay_until_imported_as_a_hint() -> Result<()> {
    let engine = SyncEngine::in_memory();
    let created = create_snapshot(&engine)?;
    created.checkpoint(&engine, None)?;
    let commit = |s: SnapshotRef| -> Result<SnapshotRef> {
        Ok(s.update_table(UpdateTableOperation::Write, "test", true)
            .build(&engine, Box::new(FileSystemCommitter::new()))?
            .commit(&engine)?
            .unwrap_post_commit_snapshot())
    };
    commit(created)?;

    // The checksum write reconstructs v0 from its checkpoint and applies commit v1.
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    assert_eq!(snapshot.crc_provenance(), SnapshotCrcProvenance::Absent);
    let (_, written) = snapshot.write_checksum(&engine)?;
    assert_eq!(
        written.crc_provenance(),
        SnapshotCrcProvenance::Current(CrcProvenance::Checkpoint {
            crc_version: 1,
            on_disk_version: Some(1),
        })
    );

    let advanced = commit(written)?;
    assert_eq!(
        advanced.crc_provenance(),
        SnapshotCrcProvenance::Current(CrcProvenance::Checkpoint {
            crc_version: 2,
            on_disk_version: Some(1),
        })
    );

    let hint = advanced.to_snapshot_hint()?;
    assert_eq!(hint.crc_provenance(), Some(advanced.crc_provenance()));
    let imported = Snapshot::builder_for("memory:///")
        .with_snapshot_hint(hint)
        .build(&engine)?;
    assert_eq!(
        imported.crc_provenance(),
        SnapshotCrcProvenance::Current(CrcProvenance::SnapshotHint {
            crc_version: 2,
            on_disk_version: Some(1),
        })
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
    // Given a checksum already written by this snapshot or another writer.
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

    // When writing the same checksum again.
    let start = Instant::now();
    let (result, returned) = snapshot.write_checksum(&engine)?;
    let elapsed = start.elapsed();
    // Then the original observation survives, including an unknown disk version after a storage
    // race.
    assert_eq!(
        returned.crc_provenance(),
        SnapshotCrcProvenance::Current(CrcProvenance::CreateTable {
            crc_version: 0,
            on_disk_version: (!use_original_snapshot).then_some(0),
        }),
    );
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
        let retained = CrcWithProvenance::from_snapshot_hint(
            Arc::new(crc),
            snapshot
                .crc_provenance()
                .retained()
                .unwrap()
                .on_disk_version(),
        );
        Arc::get_mut(&mut snapshot).unwrap().crc =
            SnapshotCrc::try_new(retained.into(), version, None)?;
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
    // Given a snapshot and storage that can reject the checksum write.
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

    let original_status = snapshot.crc_provenance();

    // When the checksum write succeeds or fails in storage.
    let result = snapshot.write_checksum(&engine);

    // Then reporting completes and the source snapshot retains its original observation.
    assert_eq!(snapshot.crc_provenance(), original_status);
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
