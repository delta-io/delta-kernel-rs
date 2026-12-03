//! Iterator wrapper that emits a metric with pre-computed `(num_files, bytes_read)`
//! exactly once -- when the inner iterator is exhausted or the wrapper is dropped.
//!
//! Used by handlers that know their counts up-front from the input `&[FileMeta]` --
//! today, JSON and Parquet `read_*_files` -- so there's no need to count items as
//! they flow. Pair with [`MetricsIterator`] (count-as-you-stream) for handlers whose
//! counts aren't known until the work happens.
//!
//! [`MetricsIterator`]: crate::metrics::MetricsIterator

use super::MetricId;

/// Emits a precomputed `(num_files, bytes_read)` payload exactly once via `emit_fn`
/// when the inner iterator finishes (either exhausted via `next` returning `None`
/// or dropped early).
pub(crate) struct PrecountedMetricsIterator<I> {
    inner: I,
    operation_id: MetricId,
    num_files: u64,
    bytes_read: u64,
    emitted: bool,
    emit_fn: fn(MetricId, u64, u64),
}

impl<I> PrecountedMetricsIterator<I> {
    /// Wrap `inner` with the precomputed counts. `emit_fn` is called once on
    /// exhaustion or drop with `(operation_id, num_files, bytes_read)`; typically a thin
    /// wrapper around `tracing::span!` so the kernel's `ReportGeneratorLayer`
    /// picks it up.
    pub(crate) fn new(
        operation_id: MetricId,
        inner: I,
        num_files: u64,
        bytes_read: u64,
        emit_fn: fn(MetricId, u64, u64),
    ) -> Self {
        Self {
            inner,
            operation_id,
            num_files,
            bytes_read,
            emitted: false,
            emit_fn,
        }
    }

    fn emit_once(&mut self) {
        if !self.emitted {
            self.emitted = true;
            (self.emit_fn)(self.operation_id, self.num_files, self.bytes_read);
        }
    }
}

impl<I: Iterator> Iterator for PrecountedMetricsIterator<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next();
        if item.is_none() {
            self.emit_once();
        }
        item
    }
}

impl<I> Drop for PrecountedMetricsIterator<I> {
    fn drop(&mut self) {
        self.emit_once();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;

    use super::*;
    use crate::metrics::{emit_json_read_completed, emit_parquet_read_completed};
    use crate::unit_test_utils::{CapturingReporter, install_thread_local_metrics_reporter};

    #[rstest]
    #[case::json(emit_json_read_completed)]
    #[case::parquet(emit_parquet_read_completed)]
    fn completion_retains_initial_operation_id(
        #[case] emit: fn(MetricId, u64, u64),
        #[values(false, true)] exhaust: bool,
        #[values(false, true)] other_thread: bool,
    ) {
        // GIVEN: a read whose identity is fixed before its iterator is consumed.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let operation_id = MetricId::new();
        let mut iterator = PrecountedMetricsIterator::new(operation_id, 0..2, 2, 37, emit);
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        assert!(reporter.events().is_empty());

        // WHEN: the iterator is exhausted repeatedly or dropped after a partial read.
        let finish = move || {
            assert_eq!(iterator.next(), Some(0));
            if exhaust {
                assert_eq!(iterator.next(), Some(1));
                assert_eq!(iterator.next(), None);
                assert_eq!(iterator.next(), None);
            }
            drop(iterator);
        };
        if other_thread {
            std::thread::spawn(move || tracing::dispatcher::with_default(&dispatch, finish))
                .join()
                .unwrap();
        } else {
            finish();
        }

        // THEN: exhaustion followed by drop still emits exactly once with the original ID.
        let events = reporter.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].context().operation_id, operation_id);
        match &events[0] {
            crate::metrics::MetricEvent {
                event: crate::metrics::KernelEvent::JsonReadCompleted(e),
                ..
            } => {
                assert_eq!((e.num_files, e.bytes_read), (2, 37))
            }
            crate::metrics::MetricEvent {
                event: crate::metrics::KernelEvent::ParquetReadCompleted(e),
                ..
            } => {
                assert_eq!((e.num_files, e.bytes_read), (2, 37))
            }
            e => panic!("unexpected read event: {e:?}"),
        }
    }
}
