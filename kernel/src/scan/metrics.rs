//! Metrics for scan log replay operations.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use crate::metrics::{MetricContext, MetricId, ScanMetadataCompleted, ScanType, TableType};

/// Metrics collected during scan log replay and read by the completion callback.
pub(crate) struct ScanMetrics {
    /// Add actions in replay input before predicate filtering and deduplication. Includes
    /// checkpoint and delta files.
    num_add_files_seen: AtomicU64,
    /// Add actions in delta-file replay input before predicate filtering and deduplication.
    num_add_files_seen_from_delta_files: AtomicU64,
    /// Add files that survived log replay (files to read). includes files that survived
    /// dataskipping, partition pruning, and add/remove deduplication.
    num_selected_add_files: AtomicU64,
    /// Number of bytes in the active add files as reported by the add action size field
    selected_add_files_bytes: AtomicU64,
    /// Remove actions in delta-file replay input before deduplication.
    num_remove_files_seen_from_delta_files: AtomicU64,
    /// Non-file actions seen (protocol, metadata, etc.).
    num_non_file_actions: AtomicU64,
    /// Files filtered by predicates (data skipping + partition pruning).
    num_predicate_filtered: AtomicU64,
    /// Peak size of the deduplication hash set.
    peak_hash_set_size: AtomicUsize,
    /// Time spent in the deduplication visitor (ns).
    dedup_visitor_time_ns: AtomicU64,
    /// Time spent transforming log actions into scan metadata (ns).
    action_transform_time_ns: AtomicU64,
    /// Time spent evaluating predicates (ns). This includes data skipping and partition pruning.
    predicate_eval_time_ns: AtomicU64,
}

impl Default for ScanMetrics {
    fn default() -> Self {
        Self {
            num_add_files_seen: AtomicU64::new(0),
            num_add_files_seen_from_delta_files: AtomicU64::new(0),
            num_selected_add_files: AtomicU64::new(0),
            selected_add_files_bytes: AtomicU64::new(0),
            num_remove_files_seen_from_delta_files: AtomicU64::new(0),
            num_non_file_actions: AtomicU64::new(0),
            num_predicate_filtered: AtomicU64::new(0),
            peak_hash_set_size: AtomicUsize::new(0),
            dedup_visitor_time_ns: AtomicU64::new(0),
            action_transform_time_ns: AtomicU64::new(0),
            predicate_eval_time_ns: AtomicU64::new(0),
        }
    }
}

impl ScanMetrics {
    pub(crate) fn record_add_file_seen(&self, is_from_delta_file: bool) {
        self.num_add_files_seen.fetch_add(1, Ordering::Relaxed);
        if is_from_delta_file {
            self.num_add_files_seen_from_delta_files
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record that we've seen a selected add file, plus its size
    pub(crate) fn record_selected_add_file(&self, bytes: u64) {
        self.num_selected_add_files.fetch_add(1, Ordering::Relaxed);
        self.selected_add_files_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn incr_remove_files_seen_from_delta_files(&self) {
        self.num_remove_files_seen_from_delta_files
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn incr_non_file_actions(&self) {
        self.num_non_file_actions.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn add_predicate_filtered(&self, value: u64) {
        self.num_predicate_filtered
            .fetch_add(value, Ordering::Relaxed);
    }

    pub(crate) fn update_peak_hash_set_size(&self, value: usize) {
        self.peak_hash_set_size.fetch_max(value, Ordering::Relaxed);
    }

    pub(crate) fn add_dedup_visitor_time_ns(&self, duration_ns: u64) {
        self.dedup_visitor_time_ns
            .fetch_add(duration_ns, Ordering::Relaxed);
    }

    pub(crate) fn add_action_transform_time_ns(&self, duration_ns: u64) {
        self.action_transform_time_ns
            .fetch_add(duration_ns, Ordering::Relaxed);
    }

    pub(crate) fn add_predicate_eval_time_ns(&self, duration_ns: u64) {
        self.predicate_eval_time_ns
            .fetch_add(duration_ns, Ordering::Relaxed);
    }

    /// Snapshot all counters into a [`ScanMetadataCompleted`] event payload.
    pub(crate) fn to_event(
        &self,
        operation_id: MetricId,
        is_catalog_managed: bool,
        correlation_id: Option<Arc<str>>,
        duration: Duration,
    ) -> ScanMetadataCompleted {
        ScanMetadataCompleted {
            ctx: MetricContext {
                correlation_id,
                ..MetricContext::new(operation_id)
            },
            table_type: TableType::from_catalog_managed(is_catalog_managed),
            scan_type: ScanType::Full,
            duration,
            num_add_files_seen: self.num_add_files_seen.load(Ordering::Relaxed),
            num_add_files_seen_from_delta_files: self
                .num_add_files_seen_from_delta_files
                .load(Ordering::Relaxed),
            num_selected_add_files: self.num_selected_add_files.load(Ordering::Relaxed),
            selected_add_files_bytes: self.selected_add_files_bytes.load(Ordering::Relaxed),
            num_remove_files_seen_from_delta_files: self
                .num_remove_files_seen_from_delta_files
                .load(Ordering::Relaxed),
            num_non_file_actions: self.num_non_file_actions.load(Ordering::Relaxed),
            num_predicate_filtered: self.num_predicate_filtered.load(Ordering::Relaxed),
            peak_hash_set_size: self.peak_hash_set_size.load(Ordering::Relaxed),
            dedup_visitor_time: Duration::from_nanos(
                self.dedup_visitor_time_ns.load(Ordering::Relaxed),
            ),
            action_transform_time: Duration::from_nanos(
                self.action_transform_time_ns.load(Ordering::Relaxed),
            ),
            predicate_eval_time: Duration::from_nanos(
                self.predicate_eval_time_ns.load(Ordering::Relaxed),
            ),
        }
    }
}
