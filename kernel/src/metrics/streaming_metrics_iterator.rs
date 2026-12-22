//! Iterator wrapper that counts items as they stream and emits the kernel's standard
//! `"storage"` tracing span on drop. Used by [`MeteredStorageHandler`] for handlers
//! whose counts are only known as items flow (`list_from`, `read_files`).
//!
//! The span fires on the thread that drops the iterator (the caller's thread),
//! avoiding background-thread emission where no tracing subscriber may be installed.
//!
//! [`MeteredStorageHandler`]: crate::metrics::MeteredStorageHandler

use std::time::Instant;

use bytes::Bytes;

use crate::metrics::MetricId;
use crate::metrics::events::STORAGE_SPAN;
use crate::utils::PhantomType;
use crate::{FileMeta, KernelResultIterator};

/// Counts items observed and emits a `"storage"` span on drop. The type parameter
/// `T` selects whether bytes are counted: `Bytes` counts bytes, `FileMeta` does not.
pub(crate) struct MetricsIterator<I, T> {
    inner: I,
    operation_id: MetricId,
    name: &'static str,
    start: Instant,
    num_files: u64,
    bytes_read: u64,
    _phantom: PhantomType<T>,
}

impl<I, T> MetricsIterator<I, T> {
    pub(crate) fn new(
        operation_id: MetricId,
        inner: I,
        name: &'static str,
        start: Instant,
    ) -> Self {
        Self {
            inner,
            operation_id,
            name,
            start,
            num_files: 0,
            bytes_read: 0,
            _phantom: PhantomType::default(),
        }
    }

    fn record_file(&mut self) {
        self.num_files += 1;
    }

    fn record_bytes(&mut self, n: u64) {
        self.num_files += 1;
        self.bytes_read += n;
    }
}

impl<I, T> Drop for MetricsIterator<I, T> {
    fn drop(&mut self) {
        emit_storage_span(
            self.operation_id,
            self.name,
            self.start.elapsed(),
            StorageFields::Counts {
                num_files: self.num_files,
                bytes_read: self.bytes_read,
            },
        );
    }
}

pub(super) enum StorageFields {
    Counts {
        num_files: u64,
        bytes_read: u64,
    },
    Outcome {
        success: bool,
        payload_bytes: Option<u64>,
    },
}

/// Emit one storage span with the fields specific to the completed operation.
pub(super) fn emit_storage_span(
    operation_id: MetricId,
    name: &'static str,
    elapsed: std::time::Duration,
    fields: StorageFields,
) {
    let (num_files, bytes_read, success, payload_bytes) = match fields {
        StorageFields::Counts {
            num_files,
            bytes_read,
        } => (Some(num_files), Some(bytes_read), None, None),
        StorageFields::Outcome {
            success,
            payload_bytes,
        } => (None, None, Some(success), payload_bytes),
    };
    // Storage ops > 584 years (u64::MAX nanos) imply a bug, not a metric we care about.
    let duration_ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
    let _span = tracing::span!(
        tracing::Level::INFO,
        STORAGE_SPAN,
        operation_id = %operation_id,
        report = tracing::field::Empty,
        name = name,
        num_files = num_files,
        bytes_read = bytes_read,
        success = success,
        payload_bytes = payload_bytes,
        duration_ns = duration_ns,
    );
}

impl<I> Iterator for MetricsIterator<I, FileMeta>
where
    I: KernelResultIterator<FileMeta>,
{
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next();
        if matches!(item, Some(Ok(_))) {
            self.record_file();
        }
        item
    }
}

impl<I> Iterator for MetricsIterator<I, Bytes>
where
    I: KernelResultIterator<Bytes>,
{
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next();
        if let Some(Ok(ref bytes)) = item {
            self.record_bytes(bytes.len() as u64);
        }
        item
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;

    use super::*;
    use crate::metrics::{MetricEvent, StorageListCompleted, StorageReadCompleted};
    use crate::unit_test_utils::{CapturingReporter, install_thread_local_metrics_reporter};
    use crate::{KernelError, KernelResult};

    fn finish<I: Iterator>(mut iterator: I, exhaust: bool) {
        assert!(iterator.next().is_some());
        if exhaust {
            while iterator.next().is_some() {}
            assert!(iterator.next().is_none());
        }
    }

    #[rstest]
    fn storage_completion_retains_initial_operation_id(
        #[values(false, true)] read: bool,
        #[values(false, true)] exhaust: bool,
        #[values(false, true)] other_thread: bool,
    ) {
        // GIVEN: list/read iterators whose middle item fails after one successful item.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let operation_id = MetricId::new();
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let start = Instant::now();
        let file = FileMeta {
            location: url::Url::parse("memory:///file").unwrap(),
            last_modified: 0,
            size: 8,
        };
        let results = |value| [Ok(value), Err(KernelError::generic("read failed"))].into_iter();
        let work = move || {
            if read {
                finish(
                    MetricsIterator::<_, Bytes>::new(
                        operation_id,
                        results(Bytes::from_static(b"contents")),
                        StorageReadCompleted::NAME,
                        start,
                    ),
                    exhaust,
                );
            } else {
                let values: std::array::IntoIter<KernelResult<FileMeta>, 2> =
                    [Ok(file), Err(KernelError::generic("list failed"))].into_iter();
                finish(
                    MetricsIterator::<_, FileMeta>::new(
                        operation_id,
                        values,
                        StorageListCompleted::NAME,
                        start,
                    ),
                    exhaust,
                );
            }
        };
        assert!(reporter.events().is_empty());

        // WHEN: consumption and drop happen on the originating or another thread.
        if other_thread {
            std::thread::spawn(move || tracing::dispatcher::with_default(&dispatch, work))
                .join()
                .unwrap();
        } else {
            work();
        }

        // THEN: a failed item contributes no counts, and the completion preserves the initial ID.
        let events = reporter.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].context().operation_id, operation_id);
        match &events[0] {
            MetricEvent::StorageReadCompleted(e) => assert_eq!((e.num_files, e.bytes_read), (1, 8)),
            MetricEvent::StorageListCompleted(e) => assert_eq!(e.num_files, 1),
            e => panic!("unexpected storage event: {e:?}"),
        }
    }
}
