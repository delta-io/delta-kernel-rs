//! [`MeteredParquetHandler`] wraps any [`ParquetHandler`] so each Parquet data read
//! emits the kernel's standard `ParquetReadCompleted` span, carrying
//! `(num_files, bytes_read)` exactly once when the returned iterator is exhausted or
//! dropped. Writes report on return.

use std::sync::Arc;
use std::time::Instant;

use crate::metrics::events::{emit_parquet_read_completed, emit_parquet_write_completed};
use crate::metrics::{MetricId, PrecountedMetricsIterator};
use crate::schema::SchemaRef;
use crate::{
    CancellationTokenRef, EngineData, FileDataReadResultIterator, FileMeta, FileSize, KernelResult,
    KernelResultIterator, ParquetFooter, ParquetHandler, ParquetReadOptions, PredicateRef,
};

/// Decorator over an engine-provided `Arc<dyn ParquetHandler>` that emits a
/// `ParquetReadCompleted` span on every Parquet data read, including exact reads.
/// Each `write_parquet_file` emits a `ParquetWriteCompleted` metric on success or error.
pub struct MeteredParquetHandler {
    inner: Arc<dyn ParquetHandler>,
}

impl MeteredParquetHandler {
    /// Wrap `inner`. Debug-asserts that `inner` is not already a [`MeteredParquetHandler`]
    /// so spans are emitted exactly once.
    pub fn new(inner: Arc<dyn ParquetHandler>) -> Self {
        debug_assert!(
            !inner.any_ref().is::<MeteredParquetHandler>(),
            "MeteredParquetHandler wraps another MeteredParquetHandler; \
             remove the outer wrap to avoid double-counting metrics",
        );
        Self { inner }
    }
}

impl std::fmt::Debug for MeteredParquetHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MeteredParquetHandler")
            .finish_non_exhaustive()
    }
}

impl MeteredParquetHandler {
    /// Wraps `inner` so it emits a `ParquetReadCompleted` span carrying `num_files` and the summed
    /// `bytes_read` of `files` when the iterator is exhausted or dropped.
    fn meter(
        operation_id: MetricId,
        files: &[FileMeta],
        inner: FileDataReadResultIterator,
    ) -> FileDataReadResultIterator {
        let num_files = files.len() as u64;
        let bytes_read = files.iter().map(|f| f.size).sum();
        Box::new(PrecountedMetricsIterator::new(
            operation_id,
            inner,
            num_files,
            bytes_read,
            emit_parquet_read_completed,
        ))
    }
}

impl ParquetHandler for MeteredParquetHandler {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        let operation_id = MetricId::new();
        let inner = self
            .inner
            .read_parquet_files(files, physical_schema, predicate)?;
        Ok(Self::meter(operation_id, files, inner))
    }

    fn read_parquet_files_with_cancellation(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        let operation_id = MetricId::new();
        let inner = self.inner.read_parquet_files_with_cancellation(
            files,
            physical_schema,
            predicate,
            cancellation_token,
        )?;
        Ok(Self::meter(operation_id, files, inner))
    }

    fn read_parquet_file_with_options(
        &self,
        file: &FileMeta,
        read_schema: SchemaRef,
        options: ParquetReadOptions,
    ) -> KernelResult<FileDataReadResultIterator> {
        let operation_id = MetricId::new();
        let inner = self
            .inner
            .read_parquet_file_with_options(file, read_schema, options)?;
        Ok(Self::meter(operation_id, std::slice::from_ref(file), inner))
    }

    fn write_parquet_file(
        &self,
        location: url::Url,
        data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        let operation_id = MetricId::new();
        let start = Instant::now();
        let result = self.inner.write_parquet_file(location, data);
        emit_parquet_write_completed(operation_id, start.elapsed(), result.as_ref().ok().copied());
        result
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        self.inner.read_parquet_footer(file)
    }

    fn read_parquet_footer_with_cancellation(
        &self,
        file: &FileMeta,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<ParquetFooter> {
        self.inner
            .read_parquet_footer_with_cancellation(file, cancellation_token)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use url::Url;

    use super::*;
    use crate::KernelError;
    use crate::expressions::col;
    use crate::metrics::MetricEvent;
    use crate::schema::schema_ref;
    use crate::unit_test_utils::{
        CapturingReporter, TestCancellationToken, install_thread_local_metrics_reporter,
    };

    const WRITE_DELAY: std::time::Duration = std::time::Duration::from_millis(1);

    #[derive(Debug, Default)]
    struct StubParquetHandler {
        /// Set when the cancellation-aware read variant is invoked, so a test can assert the
        /// metered wrapper forwards to it (rather than the plain read).
        cancellation_read_called: std::sync::atomic::AtomicBool,
        write_size: Option<FileSize>,
    }

    impl ParquetHandler for StubParquetHandler {
        fn read_parquet_files(
            &self,
            _files: &[FileMeta],
            _physical_schema: SchemaRef,
            _predicate: Option<PredicateRef>,
        ) -> KernelResult<FileDataReadResultIterator> {
            Ok(Box::new(std::iter::empty()))
        }

        fn read_parquet_files_with_cancellation(
            &self,
            _files: &[FileMeta],
            _physical_schema: SchemaRef,
            _predicate: Option<PredicateRef>,
            _cancellation_token: Option<CancellationTokenRef>,
        ) -> KernelResult<FileDataReadResultIterator> {
            self.cancellation_read_called
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(Box::new(std::iter::empty()))
        }

        fn write_parquet_file(
            &self,
            _location: Url,
            _data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
        ) -> KernelResult<FileSize> {
            std::thread::sleep(WRITE_DELAY);
            self.write_size.ok_or_else(|| {
                crate::KernelError::generic("StubParquetHandler does not support writes")
            })
        }

        fn read_parquet_footer(&self, _file: &FileMeta) -> KernelResult<ParquetFooter> {
            unreachable!("not exercised in these tests")
        }
    }

    fn fake_file(name: &str, size: u64) -> FileMeta {
        FileMeta {
            location: Url::parse(&format!("memory:///_delta_log/{name}")).unwrap(),
            last_modified: 0,
            size,
        }
    }

    fn install_capture() -> (Arc<CapturingReporter>, tracing::subscriber::DefaultGuard) {
        let reporter = Arc::new(CapturingReporter::default());
        let guard = install_thread_local_metrics_reporter(reporter.clone());
        (reporter, guard)
    }

    fn delta_schema() -> SchemaRef {
        schema_ref! { nullable "x": INTEGER }
    }

    #[rstest::rstest]
    #[case::nonempty(Some(42))]
    #[case::empty(Some(0))]
    #[case::failure(None)]
    fn write_parquet_file_reports_one_event_and_preserves_result(
        #[case] write_size: Option<FileSize>,
    ) {
        // GIVEN: The handler returns a known file size or an error.
        let (reporter, _guard) = install_capture();
        let handler = MeteredParquetHandler::new(Arc::new(StubParquetHandler {
            write_size,
            ..Default::default()
        }));
        let path = fake_file("out.parquet", 0).location;

        // WHEN: The caller writes one file.
        let start = Instant::now();
        let result = handler.write_parquet_file(path, Box::new(std::iter::empty()));
        let elapsed = start.elapsed();

        // THEN: The result and the event distinguish empty files from failed writes.
        match write_size {
            Some(size) => assert_eq!(result.unwrap(), size),
            None => assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("does not support writes")
            ),
        }
        let events = reporter.events();
        let [MetricEvent::ParquetWriteCompleted(write)] = events.as_slice() else {
            panic!("unexpected events: {events:?}");
        };
        assert_ne!(write.ctx.operation_id, MetricId::nil());
        assert_eq!(write.bytes_written, write_size);
        assert!((WRITE_DELAY..=elapsed).contains(&write.duration));
    }

    #[rstest::rstest]
    #[case::filter(ParquetReadOptions::default().with_row_filter(Arc::new(col!("x").is_null())))]
    #[case::projection(ParquetReadOptions::default().with_output_schema(schema_ref! {}))]
    #[case::explicit_schema(ParquetReadOptions::default().with_output_schema(delta_schema()))]
    #[case::offset(ParquetReadOptions::default().with_result_offset(1))]
    #[case::limit(ParquetReadOptions::default().with_result_limit(0))]
    #[case::selection(ParquetReadOptions::default().with_row_selection(
        crate::FileRowSelection::from_ranges(vec![]).unwrap()
    ))]
    fn exact_read_default_rejects_options_before_legacy_delegation(
        #[case] options: ParquetReadOptions,
    ) {
        let stub = Arc::new(StubParquetHandler::default());
        let handler = MeteredParquetHandler::new(stub.clone());
        let result = handler.read_parquet_file_with_options(
            &fake_file("data.parquet", 1),
            delta_schema(),
            options,
        );
        let error = result.err().unwrap();
        assert!(matches!(
            error.without_backtrace(),
            KernelError::Unsupported(_)
        ));
        assert!(
            !stub
                .cancellation_read_called
                .load(std::sync::atomic::Ordering::SeqCst)
        );
    }

    #[rstest::rstest]
    fn exact_read_default_accepts_unprojected_reads(#[values(false, true)] cancellation: bool) {
        let stub = StubParquetHandler::default();
        let mut options = ParquetReadOptions::default();
        if cancellation {
            options = options.with_cancellation_token(Arc::new(TestCancellationToken::default()));
        }
        let rows = stub
            .read_parquet_file_with_options(&fake_file("data.parquet", 1), delta_schema(), options)
            .unwrap();
        assert_eq!(rows.count(), 0);
        assert!(
            stub.cancellation_read_called
                .load(std::sync::atomic::Ordering::SeqCst)
        );
    }

    #[rstest::rstest]
    fn read_parquet_data_emits_parquet_read_completed(#[values(false, true)] exact: bool) {
        let (reporter, _guard) = install_capture();
        let inner: Arc<dyn ParquetHandler> = Arc::new(StubParquetHandler::default());
        let handler = MeteredParquetHandler::new(inner);

        let files = vec![fake_file("a.parquet", 256), fake_file("b.parquet", 1024)];
        let iter = if exact {
            handler.read_parquet_file_with_options(
                &files[0],
                delta_schema(),
                ParquetReadOptions::default(),
            )
        } else {
            handler.read_parquet_files(&files, delta_schema(), None)
        }
        .unwrap();
        let _: Vec<_> = iter.collect();

        let events = reporter.events();
        let reads: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                MetricEvent::ParquetReadCompleted(read) => Some(read),
                _ => None,
            })
            .collect();
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].num_files, if exact { 1 } else { 2 });
        assert_eq!(reads[0].bytes_read, if exact { 256 } else { 1280 });
    }

    #[rstest::rstest]
    #[case::exhaust(false)]
    #[case::drop(true)]
    fn read_parquet_files_emits_once_after_thread_handoff(#[case] drop_early: bool) {
        // GIVEN: independent reads created on the initiating thread.
        let (reporter, _guard) = install_capture();
        let handler = MeteredParquetHandler::new(Arc::new(StubParquetHandler::default()));
        let files = vec![fake_file("a.parquet", 256), fake_file("b.parquet", 1024)];
        let first = handler
            .read_parquet_files(&files, delta_schema(), None)
            .unwrap();
        let second = handler
            .read_parquet_files(&files, delta_schema(), None)
            .unwrap();
        assert!(reporter.events().is_empty());
        let dispatch = tracing::dispatcher::get_default(Clone::clone);

        // WHEN: each iterator completes or drops on another thread.
        std::thread::spawn(move || {
            tracing::dispatcher::with_default(&dispatch, || {
                for mut iter in [first, second] {
                    if !drop_early {
                        while iter.next().is_some() {}
                        assert!(iter.next().is_none());
                    }
                }
            })
        })
        .join()
        .unwrap();

        // THEN: each read emits once, with a distinct nonnil operation identity.
        let events = reporter.events();
        assert_eq!(events.len(), 2);
        assert_ne!(
            events[0].context().operation_id,
            events[1].context().operation_id
        );
        for event in events {
            assert_ne!(event.context().operation_id.as_bytes(), [0; 16]);
            assert!(event.context().correlation_id.is_none());
            let MetricEvent::ParquetReadCompleted(event) = event else {
                panic!("expected ParquetReadCompleted");
            };
            assert_eq!(event.num_files, 2);
            assert_eq!(event.bytes_read, 1280);
        }
    }

    // The metered wrapper's cancellation-aware read must forward to the inner handler's
    // cancellation-aware read (not the plain one) AND still emit the metrics span.
    #[test]
    fn metered_wrapper_forwards_cancellation_read_and_emits_metrics() {
        let (reporter, _guard) = install_capture();
        let stub = Arc::new(StubParquetHandler::default());
        let handler = MeteredParquetHandler::new(stub.clone() as Arc<dyn ParquetHandler>);

        let files = vec![fake_file("a.parquet", 256), fake_file("b.parquet", 1024)];
        let iter = handler
            .read_parquet_files_with_cancellation(&files, delta_schema(), None, None)
            .unwrap();
        let _: Vec<_> = iter.collect();

        assert!(
            stub.cancellation_read_called
                .load(std::sync::atomic::Ordering::SeqCst),
            "metered wrapper must forward to the inner cancellation-aware read"
        );
        let events = reporter.events();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, MetricEvent::ParquetReadCompleted(_))),
            "cancellation-aware read must still emit ParquetReadCompleted"
        );
    }

    #[test]
    fn read_parquet_files_emits_zero_event_for_empty_input() {
        let (reporter, _guard) = install_capture();
        let inner: Arc<dyn ParquetHandler> = Arc::new(StubParquetHandler::default());
        let handler = MeteredParquetHandler::new(inner);

        let iter = handler
            .read_parquet_files(&[], delta_schema(), None)
            .unwrap();
        let _: Vec<_> = iter.collect();

        let events = reporter.events();
        let read = events
            .iter()
            .find(|e| matches!(e, MetricEvent::ParquetReadCompleted(_)))
            .expect("expected zero-valued ParquetReadCompleted");
        let MetricEvent::ParquetReadCompleted(e) = read else {
            unreachable!();
        };
        assert_eq!(e.num_files, 0);
        assert_eq!(e.bytes_read, 0);
    }

    #[test]
    #[should_panic(expected = "wraps another MeteredParquetHandler")]
    fn new_panics_on_double_wrap() {
        let inner: Arc<dyn ParquetHandler> = Arc::new(StubParquetHandler::default());
        let once: Arc<dyn ParquetHandler> = Arc::new(MeteredParquetHandler::new(inner));
        let _twice = MeteredParquetHandler::new(once);
    }
}
