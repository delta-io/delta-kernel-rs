//! Reader lifetime, cache semantics, and observability through real synchronous engine reads.

use std::sync::Arc;

use rstest::rstest;

use super::super::snapshot_crc::SnapshotCrc;
use crate::crc::{DomainMetadataState, SetTransactionState};
use crate::engine::sync::SyncEngine;
use crate::engine::{CancellableEngine, CountingEngine};
use crate::metrics::MetricEvent;
use crate::unit_test_utils::recording_reads::{Read, RecordingReads};
use crate::unit_test_utils::{
    CapturingReporter, TestCancellationToken, install_thread_local_metrics_reporter,
};
use crate::{CancellationTokenRef, KernelError, Snapshot};

#[rstest]
#[case::json("v2-checkpoints-json-with-sidecars", vec![Read::Json])]
#[case::parquet("v2-checkpoints-parquet-with-sidecars", vec![Read::Footer, Read::Parquet])]
fn checkpoint_summary_shares_root_with_info(
    #[case] table: &str,
    #[case] mut expected: Vec<Read>,
    #[values(false, true)] summary_first: bool,
) -> crate::Result<()> {
    let (_, original, _tempdir) = crate::unit_test_utils::load_test_table(table)?;
    let mut segment = original.log_segment().clone();
    segment.last_checkpoint_metadata = None;
    let snapshot = Snapshot::new(segment, original.table_configuration().clone())?;
    let reads = RecordingReads::new(None);
    let engine = reads.engine();
    let reader = snapshot
        .reader()
        .with_cancellation_token(reads.token.clone() as CancellationTokenRef);
    if summary_first {
        let summary = reader.get_checkpoint_summary(&engine)?.unwrap();
        assert!(summary.num_sidecars() > 0);
        assert_eq!(*reads.events.lock().unwrap(), expected);
        assert!(snapshot.cached_checkpoint_info().is_none());
        assert!(Arc::ptr_eq(
            &summary,
            &snapshot
                .reader()
                .get_checkpoint_summary(&CountingEngine::new_no_io(Arc::new(SyncEngine::new())))?
                .unwrap()
        ));
    }

    // Neither fixture supplies a schema tag. Only complete discovery needs the sidecar footer.
    let info = reader.get_checkpoint_info(&engine)?.unwrap();
    expected.push(Read::Footer);
    assert_eq!(*reads.events.lock().unwrap(), expected);
    let summary = snapshot
        .reader()
        .get_checkpoint_summary(&CountingEngine::new_no_io(Arc::new(SyncEngine::new())))?
        .unwrap();
    assert!(std::ptr::eq(info.summary(), summary.as_ref()));
    assert!(Arc::ptr_eq(
        &info,
        &snapshot
            .reader()
            .get_checkpoint_info(&CountingEngine::new_no_io(Arc::new(SyncEngine::new())))?
            .unwrap()
    ));
    Ok(())
}

#[test]
fn checkpoint_summary_without_a_base_skips_io() -> crate::Result<()> {
    let snapshot =
        Snapshot::builder_for("tests/data/app-txn-no-checkpoint").build(&SyncEngine::new())?;
    assert!(
        snapshot
            .reader()
            .get_checkpoint_summary(&CountingEngine::new_no_io(Arc::new(SyncEngine::new())))?
            .is_none()
    );
    assert!(
        snapshot
            .reader()
            .get_checkpoint_info(&CountingEngine::new_no_io(Arc::new(SyncEngine::new())))?
            .is_none()
    );
    Ok(())
}

#[test]
fn checkpoint_info_retries_a_cancelled_handler_footer_and_caches_success() -> crate::Result<()> {
    // The matching hint supplies the sidecars but lacks the sidecar schema.
    let (_, snapshot, _tempdir) =
        crate::unit_test_utils::load_test_table("v2-checkpoints-parquet-with-sidecars")?;
    let summary = snapshot
        .reader()
        .get_checkpoint_summary(&CountingEngine::new_no_io(Arc::new(SyncEngine::new())))?
        .unwrap();
    let cancelled = RecordingReads::new(Some(Read::Footer));
    let result = snapshot
        .reader()
        .with_cancellation_token(cancelled.token.clone() as CancellationTokenRef)
        .get_checkpoint_info(&cancelled.engine());
    assert!(matches!(result, Err(KernelError::Cancelled)));
    assert_eq!(*cancelled.events.lock().unwrap(), [Read::Footer]);
    assert!(snapshot.cached_checkpoint_info().is_none());

    let reads = RecordingReads::new(None);
    let engine = reads.engine();
    let reader = snapshot
        .reader()
        .with_cancellation_token(reads.token.clone() as CancellationTokenRef);
    let info = reader.get_checkpoint_info(&engine)?.unwrap();
    assert!(std::ptr::eq(info.summary(), summary.as_ref()));
    assert!(info.summary().num_sidecars() > 0);
    let again = snapshot.reader().get_checkpoint_info(&engine)?.unwrap();
    assert!(Arc::ptr_eq(&info, &again));
    assert_eq!(*reads.events.lock().unwrap(), [Read::Footer]);
    Ok(())
}

/// Independent readers neither inherit a completed build token nor alter another reader's scope.
#[test]
fn reader_scopes_are_independent_and_release_their_tokens() {
    // GIVEN: readers share a snapshot but have independent cancellation scopes.
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::new();
    let build_token = Arc::new(TestCancellationToken::default());
    let snapshot = Snapshot::builder_for("tests/data/app-txn-no-checkpoint")
        .with_cancellation_token(build_token.clone() as CancellationTokenRef)
        .build(&engine)
        .unwrap();
    assert_eq!(Arc::strong_count(&build_token), 1);
    build_token.cancel();

    let token: CancellationTokenRef = Arc::new(TestCancellationToken::cancelled());
    let weak = Arc::downgrade(&token);
    // WHEN: cancelled and independent readers look up the same transaction.
    let cancelled = snapshot.reader().with_cancellation_token(token);
    let independent =
        snapshot.reader().with_cancellation_token(
            Arc::new(TestCancellationToken::default()) as CancellationTokenRef
        );
    assert!(matches!(
        cancelled.get_app_id_version("my-app", &engine),
        Err(KernelError::Cancelled)
    ));
    assert_eq!(
        independent.get_app_id_version("my-app", &engine).unwrap(),
        Some(3)
    );
    assert_eq!(
        snapshot
            .reader()
            .get_app_id_version("my-app", &engine)
            .unwrap(),
        Some(3)
    );
    let unscoped = cancelled.with_cancellation_token(None);
    assert!(weak.upgrade().is_none());
    assert_eq!(
        unscoped.get_app_id_version("my-app", &engine).unwrap(),
        Some(3)
    );

    let token: CancellationTokenRef = Arc::new(TestCancellationToken::default());
    let weak = Arc::downgrade(&token);
    let reader = snapshot.reader().with_cancellation_token(token);
    reader.get_app_id_version("my-app", &engine).unwrap();
    drop(reader);
    assert!(weak.upgrade().is_none());
    // THEN: each lookup, including failures, has its own nonnil operation ID.
    let events = reporter.events();
    let ids: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            MetricEvent::SetTransactionLoadSuccess(_)
            | MetricEvent::SetTransactionLoadFailure { .. } => Some(event.context().operation_id),
            _ => None,
        })
        .collect();
    assert!(ids.len() > 1);
    assert!(ids.iter().all(|id| id.as_bytes() != [0; 16]));
    assert_eq!(
        ids.iter().collect::<std::collections::HashSet<_>>().len(),
        ids.len()
    );
}

#[rstest]
#[case::footer("v2-classic-checkpoint-parquet", 0)]
#[case::json("v2-checkpoints-json-with-sidecars", 1)]
fn checkpoint_info_retries_after_handler_cancellation(
    #[case] table: &str,
    #[case] metadata_queries: u64,
) -> crate::Result<()> {
    // GIVEN: without a hint, discovery must read the Parquet footer or the JSON root.
    let (engine, snapshot, _tempdir) = crate::unit_test_utils::load_test_table(table)?;
    let mut segment = snapshot.log_segment().clone();
    segment.last_checkpoint_metadata = None;
    let snapshot = Snapshot::new(segment, snapshot.table_configuration().clone())?;
    let engine = crate::engine::DelegatingEngine::new(engine).without_plan_executor();

    // WHEN: the first reader is already cancelled.
    let token: CancellationTokenRef = Arc::new(TestCancellationToken::cancelled());
    let reader = snapshot.reader().with_cancellation_token(token);
    let resolved = reader.read(&engine, |snapshot, engine| {
        Ok(snapshot.checkpoint_info_with_metrics(engine).unwrap())
    })?;

    // THEN: cancellation leaves the cache empty and another reader can retry.
    assert!(matches!(resolved.result, Err(KernelError::Cancelled)));
    assert_eq!(resolved.metrics.metadata_query_calls, metadata_queries);
    assert!(snapshot.cached_checkpoint_info().is_none());
    assert!(snapshot.reader().get_checkpoint_info(&engine)?.is_some());
    assert!(snapshot.cached_checkpoint_info().is_some());
    Ok(())
}

/// An unscoped reader preserves cancellation already supplied by the original engine.
#[test]
fn unscoped_reader_preserves_engine_cancellation() {
    let engine = SyncEngine::new();
    let snapshot = Snapshot::builder_for("tests/data/app-txn-no-checkpoint")
        .build(&engine)
        .unwrap();
    let engine = CancellableEngine::new(&engine, Arc::new(TestCancellationToken::cancelled()));
    assert!(matches!(
        snapshot.reader().get_app_id_version("my-app", &engine),
        Err(KernelError::Cancelled)
    ));
}

/// Complete CRC misses and all cache hits avoid I/O; partial misses still honor cancellation.
#[rstest]
fn reader_crc_cache_respects_completeness(
    #[values(false, true)] partial: bool,
    #[values(false, true)] hit: bool,
) {
    let engine = SyncEngine::new();
    let mut snapshot = Snapshot::builder_for("tests/data/crc-full")
        .build(&engine)
        .unwrap();
    if partial {
        let mut crc = snapshot.crc_at_version().unwrap().as_ref().clone();
        let DomainMetadataState::Complete(domains) = crc.domain_metadata_state else {
            panic!("fixture must have complete domains");
        };
        let SetTransactionState::Complete(transactions) = crc.set_transaction_state else {
            panic!("fixture must have complete transactions");
        };
        crc.domain_metadata_state = DomainMetadataState::Partial(domains);
        crc.set_transaction_state = SetTransactionState::Partial(transactions);
        Arc::get_mut(&mut snapshot).unwrap().crc =
            SnapshotCrc::try_new(Some(Arc::new(crc)), 0, None).unwrap();
    }
    let reader = snapshot.reader().with_cancellation_token(Arc::new(
        TestCancellationToken::cancelled(),
    ) as CancellationTokenRef);
    let domain =
        reader.get_domain_metadata(if hit { "myApp.metadata" } else { "missing" }, &engine);
    let transaction =
        reader.get_app_id_version(if hit { "spark-app-1" } else { "missing" }, &engine);
    if partial && !hit {
        assert!(matches!(domain, Err(KernelError::Cancelled)));
        assert!(matches!(transaction, Err(KernelError::Cancelled)));
    } else {
        assert_eq!(domain.unwrap(), hit.then(|| r#"{"key":"value"}"#.into()));
        assert_eq!(transaction.unwrap(), hit.then_some(42));
        assert_eq!(
            reader.get_row_tracking_high_water_mark(&engine).unwrap(),
            Some(9)
        );
    }
}

/// In-memory timestamp and feature-absent clustering reads do not reject a cancelled token.
#[test]
fn reader_no_io_getters_can_succeed_after_cancellation() {
    let engine = SyncEngine::new();
    let snapshot = Snapshot::builder_for("tests/data/table-without-dv-small")
        .build(&engine)
        .unwrap();
    let expected = snapshot.reader().get_timestamp(&engine).unwrap();
    let reader = snapshot.reader().with_cancellation_token(Arc::new(
        TestCancellationToken::cancelled(),
    ) as CancellationTokenRef);
    assert_eq!(reader.get_timestamp(&engine).unwrap(), expected);
    assert_eq!(reader.get_in_commit_timestamp(&engine).unwrap(), None);
    assert!(
        reader
            .get_clustering_column_infos(&engine)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        reader.get_physical_clustering_columns(&engine).unwrap(),
        None
    );
}

#[test]
fn domain_reads_use_the_current_request_on_a_shared_snapshot() {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::new();
    let snapshot = Snapshot::builder_for("tests/data/app-txn-no-checkpoint")
        .with_correlation_id("initial-build")
        .build(&engine)
        .unwrap();
    for request in ["first", "second"] {
        snapshot
            .reader()
            .with_correlation_id(request)
            .get_domain_metadata("missing", &engine)
            .unwrap();
    }
    let reads: Vec<_> = reporter
        .events()
        .into_iter()
        .filter_map(|event| match event {
            MetricEvent::DomainMetadataLoadSuccess(read) => {
                Some((read.ctx.operation_id, read.ctx.correlation_id))
            }
            _ => None,
        })
        .collect();
    assert_eq!(reads.len(), 2);
    assert_ne!(reads[0].0, reads[1].0);
    assert_eq!(reads[0].1.as_deref(), Some("first"));
    assert_eq!(reads[1].1.as_deref(), Some("second"));
}

/// Reader delegation preserves metadata success/failure metrics and validation errors.
#[rstest]
fn reader_preserves_metadata_metrics_and_errors(#[values(false, true)] cancelled: bool) {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::new();
    let snapshot = Snapshot::builder_for("tests/data/app-txn-no-checkpoint")
        .with_correlation_id("reader-metadata")
        .build(&engine)
        .unwrap();
    let token = Arc::new(TestCancellationToken::default());
    if cancelled {
        token.cancel();
    }
    let reader = snapshot
        .reader()
        .with_cancellation_token(token as CancellationTokenRef);
    let domain = reader.get_domain_metadata("missing", &engine);
    let txn = reader.get_app_id_version("my-app", &engine);
    assert_eq!(domain.is_err(), cancelled);
    assert_eq!(txn.is_err(), cancelled);
    let error = reader
        .get_domain_metadata("delta.reserved", &engine)
        .unwrap_err();
    assert!(error.to_string().contains("system-controlled"));

    let events = reporter.events();
    let mut metadata_events = 0;
    for event in &events {
        let failed = match event {
            MetricEvent::DomainMetadataLoadSuccess(e) => {
                assert!(!e.from_cache);
                assert_eq!(e.num_domains_returned, 0);
                false
            }
            MetricEvent::SetTransactionLoadSuccess(e) => {
                assert!(!e.from_cache);
                assert!(e.found);
                false
            }
            MetricEvent::DomainMetadataLoadFailure { .. }
            | MetricEvent::SetTransactionLoadFailure { .. } => true,
            _ => continue,
        };
        assert_ne!(event.context().operation_id.as_bytes(), [0; 16]);
        assert_eq!(failed, cancelled);
        metadata_events += 1;
    }
    assert_eq!(metadata_events, 2);
}

#[rstest]
#[case::complete(Some(2), "3", Some(2), Some(1))]
#[case::disagreeing_hint(Some(1), "3", Some(1), None)]
#[case::negative_hint(Some(-1), "3", Some(2), Some(1))]
#[case::too_few(None, "1", Some(2), None)]
#[case::malformed(None, "bad", Some(2), None)]
#[case::negative(None, "-1", Some(2), None)]
fn summary_counts_work_without_optional_features(
    #[case] hint_adds: Option<i64>,
    #[case] total: &str,
    #[case] expected_adds: Option<u64>,
    #[case] expected_removes: Option<u64>,
) -> crate::Result<()> {
    let (_, original, _tempdir) =
        crate::unit_test_utils::load_test_table("v2-checkpoints-json-with-sidecars")?;
    let mut segment = original.log_segment().clone();
    let hint = segment.last_checkpoint_metadata.as_mut().unwrap();
    hint.num_of_add_files = hint_adds;
    let version = crate::version_as_i64(hint.version)?;
    let v2 = hint.v2_checkpoint.as_mut().unwrap();
    v2.non_file_actions = Some(vec![
        crate::last_checkpoint_hint::HintAction::CheckpointMetadata(
            crate::actions::CheckpointMetadata {
                version,
                tags: Some(std::collections::HashMap::from([
                    ("numOfAddFiles".into(), "2".into()),
                    ("sidecarNumActions".into(), total.into()),
                ])),
            },
        ),
    ]);
    let snapshot = Snapshot::new(segment, original.table_configuration().clone())?;
    let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    let summary = snapshot.reader().get_checkpoint_summary(&no_io)?.unwrap();
    assert_eq!(summary.num_add_files(), expected_adds);
    assert_eq!(summary.num_remove_files(), expected_removes);
    assert_eq!(
        summary.average_file_actions_per_sidecar(),
        expected_removes.map(|removes| {
            (expected_adds.unwrap() + removes) as f64 / summary.num_sidecars() as f64
        }),
    );
    Ok(())
}
