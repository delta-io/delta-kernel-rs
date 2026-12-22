//! [`MeteredStorageHandler`] wraps any [`StorageHandler`] so it emits the kernel's
//! standard `"storage"` tracing spans. Usually reached via [`MeteredDeltaEngine`];
//! construct directly when wrapping a `StorageHandler` outside an `Engine`.
//!
//! [`MeteredDeltaEngine`]: crate::metrics::MeteredDeltaEngine

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use url::Url;

use crate::metrics::events::{
    StorageCopyCompleted, StorageDeleteCompleted, StorageHeadCompleted, StorageListCompleted,
    StoragePutCompleted, StorageReadCompleted,
};
use crate::metrics::{MetricId, MetricsIterator, StorageFields, emit_storage_span};
use crate::{
    CancellationTokenRef, FileMeta, FileSlice, KernelResult, KernelResultIterator, StorageHandler,
};

/// Decorator over an engine-provided `Arc<dyn StorageHandler>` that emits the kernel's
/// standard `"storage"` spans for each handler operation.
pub struct MeteredStorageHandler {
    inner: Arc<dyn StorageHandler>,
}

impl MeteredStorageHandler {
    /// Wrap `inner`. Debug-asserts that `inner` is not already a
    /// [`MeteredStorageHandler`] so spans are emitted exactly once.
    pub fn new(inner: Arc<dyn StorageHandler>) -> Self {
        debug_assert!(
            !inner.any_ref().is::<MeteredStorageHandler>(),
            "MeteredStorageHandler wraps another MeteredStorageHandler; \
             remove the outer wrap to avoid double-counting metrics",
        );
        Self { inner }
    }
}

impl std::fmt::Debug for MeteredStorageHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MeteredStorageHandler")
            .finish_non_exhaustive()
    }
}

/// Emits one `StorageReadCompleted` span for a single-file read. Like `copy_atomic`, it emits for
/// every call, including failed ones. A failed call counts as zero files and zero bytes.
fn emit_small_read_span(operation_id: MetricId, start: Instant, result: &KernelResult<Bytes>) {
    let (num_files, bytes_read) = match result {
        Ok(bytes) => (1, bytes.len() as u64),
        Err(_) => (0, 0),
    };
    emit_storage_span(
        operation_id,
        StorageReadCompleted::NAME,
        start.elapsed(),
        StorageFields::Counts {
            num_files,
            bytes_read,
        },
    );
}

impl StorageHandler for MeteredStorageHandler {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        let operation_id = MetricId::new();
        let start = Instant::now();
        let inner = self.inner.list_from(path, end)?;
        Ok(Box::new(MetricsIterator::<_, FileMeta>::new(
            operation_id,
            inner,
            StorageListCompleted::NAME,
            start,
        )))
    }

    // Forward the token by identity so a caller can still downcast it to recover their own.
    fn list_from_with_cancellation(
        &self,
        path: &Url,
        end: Option<&Url>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        let operation_id = MetricId::new();
        let start = Instant::now();
        let inner = self
            .inner
            .list_from_with_cancellation(path, end, cancellation_token)?;
        Ok(Box::new(MetricsIterator::<_, FileMeta>::new(
            operation_id,
            inner,
            StorageListCompleted::NAME,
            start,
        )))
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        let operation_id = MetricId::new();
        let start = Instant::now();
        let inner = self.inner.read_files(files)?;
        Ok(Box::new(MetricsIterator::<_, Bytes>::new(
            operation_id,
            inner,
            StorageReadCompleted::NAME,
            start,
        )))
    }

    fn read_files_with_cancellation(
        &self,
        files: Vec<FileSlice>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        let operation_id = MetricId::new();
        let start = Instant::now();
        let inner = self
            .inner
            .read_files_with_cancellation(files, cancellation_token)?;
        Ok(Box::new(MetricsIterator::<_, Bytes>::new(
            operation_id,
            inner,
            StorageReadCompleted::NAME,
            start,
        )))
    }

    fn read_small_file(&self, file: FileSlice) -> KernelResult<Bytes> {
        let operation_id = MetricId::new();
        let start = Instant::now();
        let result = self.inner.read_small_file(file);
        emit_small_read_span(operation_id, start, &result);
        result
    }

    fn read_small_file_with_cancellation(
        &self,
        file: FileSlice,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Bytes> {
        let operation_id = MetricId::new();
        let start = Instant::now();
        let result = self
            .inner
            .read_small_file_with_cancellation(file, cancellation_token);
        emit_small_read_span(operation_id, start, &result);
        result
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        let operation_id = MetricId::new();
        let start = Instant::now();
        let result = self.inner.copy_atomic(src, dest);
        emit_storage_span(
            operation_id,
            StorageCopyCompleted::NAME,
            start.elapsed(),
            StorageFields::Counts {
                num_files: 0,
                bytes_read: 0,
            },
        );
        result
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        metered_call(StoragePutCompleted::NAME, Some(data.len() as u64), || {
            self.inner.put(path, data, overwrite)
        })
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        metered_call(
            StorageHeadCompleted::NAME,
            /* payload_bytes */ None,
            || self.inner.head(path),
        )
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        metered_call(
            StorageDeleteCompleted::NAME,
            /* payload_bytes */ None,
            || self.inner.delete(path),
        )
    }
}

/// Report one handler call, including failures. Only put carries a payload.
fn metered_call<T>(
    name: &'static str,
    payload_bytes: Option<u64>,
    call: impl FnOnce() -> KernelResult<T>,
) -> KernelResult<T> {
    let operation_id = MetricId::new();
    let start = Instant::now();
    let result = call();
    emit_storage_span(
        operation_id,
        name,
        start.elapsed(),
        StorageFields::Outcome {
            success: result.is_ok(),
            payload_bytes,
        },
    );
    result
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::KernelError;
    use crate::metrics::MetricEvent;
    use crate::unit_test_utils::{CapturingReporter, install_thread_local_metrics_reporter};

    const CALL_DELAY: Duration = Duration::from_millis(1);

    /// Storage handler that returns N preconfigured FileMeta / byte slices.
    #[derive(Debug, Default)]
    struct StubStorageHandler {
        expected_overwrite: bool,
        list_results: Vec<FileMeta>,
        read_results: Vec<Bytes>,
    }

    impl StorageHandler for StubStorageHandler {
        fn list_from(
            &self,
            _path: &Url,
            _end: Option<&Url>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            let results: Vec<_> = self.list_results.iter().cloned().map(Ok).collect();
            Ok(Box::new(results.into_iter()))
        }

        fn read_files(
            &self,
            _files: Vec<FileSlice>,
        ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
            let results: Vec<_> = self.read_results.iter().cloned().map(Ok).collect();
            Ok(Box::new(results.into_iter()))
        }

        fn copy_atomic(&self, _src: &Url, _dest: &Url) -> KernelResult<()> {
            Ok(())
        }

        fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
            assert_eq!(data, "abc");
            assert_eq!(overwrite, self.expected_overwrite);
            self.head(path).map(|_| ())
        }

        fn head(&self, path: &Url) -> KernelResult<FileMeta> {
            std::thread::sleep(CALL_DELAY);
            self.list_results
                .iter()
                .find(|file| &file.location == path)
                .cloned()
                .ok_or_else(|| KernelError::file_not_found(path))
        }

        fn delete(&self, path: &Url) -> KernelResult<()> {
            self.head(path).map(|_| ())
        }
    }

    #[rstest::rstest]
    #[case::success(true)]
    #[case::failure(false)]
    fn storage_calls_report_once_and_preserve_results(
        #[case] success: bool,
        #[values(false, true)] overwrite: bool,
    ) {
        // GIVEN: The inner handler only succeeds for a known path.
        let (reporter, _guard) = install_capture();
        let file = fake_file_meta("known");
        let path = if success {
            file.location.clone()
        } else {
            fake_url()
        };
        let storage = MeteredStorageHandler::new(Arc::new(StubStorageHandler {
            list_results: vec![file],
            expected_overwrite: overwrite,
            read_results: vec![],
        }));

        // WHEN: Each operation runs once.
        let start = Instant::now();
        let head = storage.head(&path);
        let put = storage.put(&path, Bytes::from_static(b"abc"), overwrite);
        let delete = storage.delete(&path);
        let elapsed = start.elapsed();

        // THEN: The caller receives the original results and one event per operation.
        if success {
            assert_eq!(head.unwrap().location, path);
            put.unwrap();
            delete.unwrap();
        } else {
            for err in [head.unwrap_err(), put.unwrap_err(), delete.unwrap_err()] {
                assert!(
                    matches!(err.without_backtrace(), KernelError::FileNotFound(p) if p == path.as_str())
                );
            }
        }
        let events = reporter.events();
        let [
            MetricEvent::StorageHeadCompleted(h),
            MetricEvent::StoragePutCompleted(p),
            MetricEvent::StorageDeleteCompleted(d),
        ] = events.as_slice()
        else {
            panic!("unexpected events: {events:?}");
        };
        assert_eq!(p.payload_bytes, 3);
        assert_ne!(h.ctx.operation_id, p.ctx.operation_id);
        assert_ne!(h.ctx.operation_id, d.ctx.operation_id);
        assert_ne!(p.ctx.operation_id, d.ctx.operation_id);
        for event in &events {
            assert_ne!(event.context().operation_id, MetricId::nil());
            assert!(event.to_string().contains(&format!("success={success}")));
        }
        assert!(events[1].to_string().contains("payload_bytes=3"));
        for duration in [h.duration, p.duration, d.duration] {
            assert!(duration >= CALL_DELAY);
        }
        assert!(h.duration + p.duration + d.duration <= elapsed);
        assert_eq!([h.success, p.success, d.success], [success; 3]);
    }

    #[test]
    fn storage_outcomes_require_success_and_put_size() {
        // GIVEN: Spans missing either the handler outcome or the PUT size.
        let (reporter, _guard) = install_capture();
        for name in [
            StorageHeadCompleted::NAME,
            StorageDeleteCompleted::NAME,
            StoragePutCompleted::NAME,
        ] {
            drop(tracing::info_span!(
                crate::metrics::events::STORAGE_SPAN,
                report = tracing::field::Empty,
                name,
                payload_bytes = 0_u64
            ));
        }
        // WHEN: A missing PUT size and a zero-byte PUT both report failure.
        for payload_bytes in [None, Some(0)] {
            emit_storage_span(
                MetricId::new(),
                StoragePutCompleted::NAME,
                Duration::ZERO,
                StorageFields::Outcome {
                    success: false,
                    payload_bytes,
                },
            );
        }
        // THEN: Only the fully specified event reaches the reporter.
        assert!(matches!(
            reporter.events().as_slice(),
            [MetricEvent::StoragePutCompleted(StoragePutCompleted {
                success: false,
                payload_bytes: 0,
                ..
            })]
        ));
    }

    fn fake_url() -> Url {
        Url::parse("memory:///_delta_log/").unwrap()
    }

    fn fake_file_meta(name: &str) -> FileMeta {
        FileMeta {
            location: Url::parse(&format!("memory:///_delta_log/{name}")).unwrap(),
            last_modified: 0,
            size: 0,
        }
    }

    fn install_capture() -> (Arc<CapturingReporter>, tracing::subscriber::DefaultGuard) {
        let reporter = Arc::new(CapturingReporter::default());
        let guard = install_thread_local_metrics_reporter(reporter.clone());
        (reporter, guard)
    }

    #[test]
    fn list_from_emits_storage_list_completed() {
        let (reporter, _guard) = install_capture();
        let inner: Arc<dyn StorageHandler> = Arc::new(StubStorageHandler {
            list_results: vec![
                fake_file_meta("00000000000000000000.json"),
                fake_file_meta("00000000000000000001.json"),
            ],
            ..Default::default()
        });
        let storage = MeteredStorageHandler::new(inner);

        let iter = storage.list_from(&fake_url(), None).unwrap();
        let _: Vec<_> = iter.collect();

        let events = reporter.events();
        let listed = events
            .iter()
            .find(|e| matches!(e, MetricEvent::StorageListCompleted(_)))
            .expect("expected StorageListCompleted event");
        let MetricEvent::StorageListCompleted(e) = listed else {
            unreachable!();
        };
        assert_ne!(e.ctx.operation_id.as_bytes(), [0; 16]);
        assert_eq!(e.num_files, 2);
    }

    #[test]
    fn read_files_emits_storage_read_completed() {
        let (reporter, _guard) = install_capture();
        let inner: Arc<dyn StorageHandler> = Arc::new(StubStorageHandler {
            read_results: vec![Bytes::from(vec![0u8; 32]), Bytes::from(vec![0u8; 8])],
            ..Default::default()
        });
        let storage = MeteredStorageHandler::new(inner);

        let iter = storage.read_files(vec![]).unwrap();
        let _: Vec<_> = iter.collect();

        let events = reporter.events();
        let read = events
            .iter()
            .find(|e| matches!(e, MetricEvent::StorageReadCompleted(_)))
            .expect("expected StorageReadCompleted event");
        let MetricEvent::StorageReadCompleted(e) = read else {
            unreachable!();
        };
        assert_ne!(e.ctx.operation_id.as_bytes(), [0; 16]);
        assert_eq!(e.num_files, 2);
        assert_eq!(e.bytes_read, 40);
    }

    #[test]
    fn copy_atomic_emits_storage_copy_completed() {
        let (reporter, _guard) = install_capture();
        let inner: Arc<dyn StorageHandler> = Arc::new(StubStorageHandler::default());
        let storage = MeteredStorageHandler::new(inner);

        storage.copy_atomic(&fake_url(), &fake_url()).unwrap();

        let events = reporter.events();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, MetricEvent::StorageCopyCompleted(_)))
        );
    }

    #[test]
    #[should_panic(expected = "wraps another MeteredStorageHandler")]
    fn new_panics_on_double_wrap() {
        let inner: Arc<dyn StorageHandler> = Arc::new(StubStorageHandler::default());
        let once: Arc<dyn StorageHandler> = Arc::new(MeteredStorageHandler::new(inner));
        let _twice = MeteredStorageHandler::new(once);
    }

    /// Records the token it is handed, so a test can check what survived the metered wrapper.
    #[derive(Default)]
    struct TokenCapturingStorageHandler {
        seen: std::sync::Mutex<Option<CancellationTokenRef>>,
    }

    impl StorageHandler for TokenCapturingStorageHandler {
        fn list_from(
            &self,
            _path: &Url,
            _end: Option<&Url>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            Ok(Box::new(std::iter::empty()))
        }

        fn list_from_with_cancellation(
            &self,
            _path: &Url,
            _end: Option<&Url>,
            cancellation_token: Option<CancellationTokenRef>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            *self.seen.lock().unwrap() = cancellation_token;
            Ok(Box::new(std::iter::empty()))
        }

        fn read_files(
            &self,
            _files: Vec<FileSlice>,
        ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
            Ok(Box::new(std::iter::empty()))
        }

        fn read_files_with_cancellation(
            &self,
            _files: Vec<FileSlice>,
            cancellation_token: Option<CancellationTokenRef>,
        ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
            *self.seen.lock().unwrap() = cancellation_token;
            Ok(Box::new(std::iter::empty()))
        }

        fn copy_atomic(&self, _src: &Url, _dest: &Url) -> KernelResult<()> {
            Ok(())
        }

        fn put(&self, _path: &Url, _data: Bytes, _overwrite: bool) -> KernelResult<()> {
            Ok(())
        }

        fn head(&self, _path: &Url) -> KernelResult<FileMeta> {
            unreachable!("not exercised in these tests")
        }

        fn delete(&self, _path: &Url) -> KernelResult<()> {
            Ok(())
        }
    }

    // The wrapper forwards to the inner cancellation-aware methods and passes the token through by
    // identity, so a caller can still downcast it to recover what it supplied.
    #[rstest::rstest]
    #[case::list(true)]
    #[case::read(false)]
    fn forwards_cancellation_token_by_identity(#[case] list: bool) {
        let stub = Arc::new(TokenCapturingStorageHandler::default());
        let storage = MeteredStorageHandler::new(stub.clone());
        let token: CancellationTokenRef =
            Arc::new(crate::unit_test_utils::TestCancellationToken::default());

        if list {
            let iter = storage
                .list_from_with_cancellation(&fake_url(), None, Some(token.clone()))
                .unwrap();
            let _: Vec<_> = iter.collect();
        } else {
            let iter = storage
                .read_files_with_cancellation(vec![], Some(token.clone()))
                .unwrap();
            let _: Vec<_> = iter.collect();
        }

        let seen = stub
            .seen
            .lock()
            .unwrap()
            .clone()
            .expect("inner handler should have received the token");
        assert!(
            Arc::ptr_eq(&token, &seen),
            "the metered wrapper must not wrap or replace the token"
        );
    }

    // Metrics are still emitted when the cancellation-aware variants are used.
    #[test]
    fn cancellation_variants_still_emit_metrics() {
        let (reporter, _guard) = install_capture();
        let inner: Arc<dyn StorageHandler> = Arc::new(StubStorageHandler {
            list_results: vec![fake_file_meta("00000000000000000000.json")],
            read_results: vec![Bytes::from(vec![0u8; 4])],
            ..Default::default()
        });
        let storage = MeteredStorageHandler::new(inner);

        let _: Vec<_> = storage
            .list_from_with_cancellation(&fake_url(), None, None)
            .unwrap()
            .collect();
        let _: Vec<_> = storage
            .read_files_with_cancellation(vec![], None)
            .unwrap()
            .collect();

        let events = reporter.events();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, MetricEvent::StorageListCompleted(_)))
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, MetricEvent::StorageReadCompleted(_)))
        );
    }
}
