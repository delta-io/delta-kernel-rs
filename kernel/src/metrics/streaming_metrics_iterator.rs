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

use crate::metrics::{MetricContext, StorageOp, emit_storage_span};
use crate::utils::PhantomType;
use crate::{FileMeta, KernelResultIterator};

/// Counts successfully read items until the consumer drops the iterator.
pub(super) struct MetricsIterator<I, T: StorageItem> {
    inner: I,
    ctx: MetricContext,
    start: Instant,
    num_files: u64,
    bytes_read: u64,
    _phantom: PhantomType<T>,
}

impl<I, T: StorageItem> MetricsIterator<I, T> {
    pub(super) fn new(ctx: MetricContext, inner: I, start: Instant) -> Self {
        Self {
            inner,
            ctx,
            start,
            num_files: 0,
            bytes_read: 0,
            _phantom: PhantomType::default(),
        }
    }
}

impl<I, T: StorageItem> Iterator for MetricsIterator<I, T>
where
    I: KernelResultIterator<T>,
{
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next();
        if let Some(Ok(ref value)) = item {
            self.num_files += 1;
            self.bytes_read += value.bytes_read();
        }
        item
    }
}

impl<I, T: StorageItem> Drop for MetricsIterator<I, T> {
    fn drop(&mut self) {
        emit_storage_span(
            &self.ctx,
            self.start.elapsed(),
            T::operation(self.num_files, self.bytes_read),
        );
    }
}

/// The item type determines which counters the storage iterator reports.
pub(super) trait StorageItem {
    fn bytes_read(&self) -> u64;
    fn operation(num_files: u64, bytes_read: u64) -> StorageOp;
}

impl StorageItem for FileMeta {
    fn bytes_read(&self) -> u64 {
        0
    }

    fn operation(num_files: u64, _bytes_read: u64) -> StorageOp {
        StorageOp::List { num_files }
    }
}

impl StorageItem for Bytes {
    fn bytes_read(&self) -> u64 {
        self.len() as u64
    }

    fn operation(num_files: u64, bytes_read: u64) -> StorageOp {
        StorageOp::Read {
            num_files,
            bytes_read,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;

    use super::*;
    use crate::metrics::MetricEvent;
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
        let ctx = MetricContext::for_io(&Some("stream".into()));
        let operation_id = ctx.operation_id;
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
                        ctx,
                        results(Bytes::from_static(b"contents")),
                        start,
                    ),
                    exhaust,
                );
            } else {
                let values: std::array::IntoIter<KernelResult<FileMeta>, 2> =
                    [Ok(file), Err(KernelError::generic("list failed"))].into_iter();
                finish(
                    MetricsIterator::<_, FileMeta>::new(ctx, values, start),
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
        assert_eq!(
            events[0].context().correlation_id.as_deref(),
            Some("stream")
        );
        match &events[0] {
            MetricEvent::StorageReadCompleted(e) => assert_eq!((e.num_files, e.bytes_read), (1, 8)),
            MetricEvent::StorageListCompleted(e) => assert_eq!(e.num_files, 1),
            e => panic!("unexpected storage event: {e:?}"),
        }
    }
}
