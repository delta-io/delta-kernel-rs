//! Incremental CRC state updates via commit deltas.
//!
//! A [`CrcDelta`] aggregates the CRC-relevant changes from commits `(X, Y]`. Applying it to a
//! base CRC at `X` yields the CRC at `Y`: `Crc[X] + CrcDelta = Crc[Y]`. [`Crc::apply`] is the
//! consumer.

use std::collections::HashMap;

use tracing::warn;

use super::file_stats::{DeletionVectorStatsDelta, FileStatsDelta};
use super::{
    Crc, DeletedRecordCountsHistogram, DomainMetadataState, FileSizeHistogram, FileStats,
    FileStatsState, SetTransactionState, tracks_dv_stats,
};
use crate::Version;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::LastManifestCommit;
use crate::actions::{DomainMetadata, Metadata, Protocol, SetTransaction};

/// CRC-relevant changes aggregated over commits `(X, Y]`.
#[derive(Debug, Clone, Default)]
pub(crate) struct CrcDelta {
    /// Net file count, size changes and histograms.
    pub(crate) file_stats: FileStatsDelta,
    /// Newest protocol over `(X, Y]`, if any.
    pub(crate) protocol: Option<Protocol>,
    /// Newest metadata over `(X, Y]`, if any.
    pub(crate) metadata: Option<Metadata>,
    /// DomainMetadata actions keyed by domain, including tombstones (`removed=true`).
    pub(crate) domain_metadata: HashMap<String, DomainMetadata>,
    /// SetTransaction actions keyed by app_id.
    pub(crate) set_transactions: HashMap<String, SetTransaction>,
    /// Whether `domain_metadata` may miss changes, so the result's domains are unknown.
    pub(crate) domain_metadata_unknown: bool,
    /// Whether `set_transactions` may miss changes, so the result's transactions are unknown.
    pub(crate) set_transactions_unknown: bool,
    /// In-commit timestamp at `Y`. Replaces the base's ICT unconditionally
    /// (whether `Some` or `None`).
    pub(crate) in_commit_timestamp: Option<i64>,
    /// `lastManifestCommit` at `Y`. Replaces the base's value unconditionally (whether `Some` or
    /// `None`), since every adaptiveMetadata commit carries the value forward.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) last_manifest_commit: Option<LastManifestCommit>,
    /// Whether the file-stats portion of this delta can be applied incrementally. When `false`,
    /// [`Crc::apply`] transitions [`FileStatsState`] to `Indeterminate` and makes the
    /// deletion-vector totals unknown. Producers set this to
    /// `false` when file-stat changes cannot be tracked safely or their policy excludes
    /// incremental construction. Replay rejects unknown operations only when their commit
    /// contains file actions; transactions exclude custom operations even without file
    /// actions.
    pub(crate) is_incremental_safe: bool,
    /// Unsupported operation, when known, if `is_incremental_safe` is false.
    pub(crate) unsupported_operation: Option<String>,
    /// Why a file action's statistics are invalid, when that made `is_incremental_safe` false.
    pub(crate) invalid_file_stats: Option<String>,
}

impl CrcDelta {
    /// Convert this delta into a fresh [`Crc`] at `version`. Used when the delta represents the
    /// entire table state, such as a checkpoint or a full scan of live files.
    ///
    /// Domain metadata and set transactions are complete unless the producer marked them unknown.
    /// If the file-stats portion is not incremental-safe, file stats are
    /// [`Indeterminate`](FileStatsState::Indeterminate).
    ///
    /// Returns `None` if protocol or metadata are missing (both are required for a valid CRC).
    pub(crate) fn into_complete_crc(self, version: Version) -> Option<Crc> {
        let deletion_vector_stats = self.deletion_vector_stats();
        let protocol = self.protocol?;
        let metadata = self.metadata?;
        let deletion_vector_stats =
            deletion_vector_stats.filter(|_| tracks_dv_stats(&protocol, &metadata));
        // Drop tombstones (a from-scratch state has no prior domains to remove).
        let domain_metadata_state = if self.domain_metadata_unknown {
            DomainMetadataState::Partial(HashMap::new())
        } else {
            DomainMetadataState::Complete(
                self.domain_metadata
                    .into_iter()
                    .filter(|(_, dm)| !dm.is_removed())
                    .collect(),
            )
        };
        let set_transaction_state = if self.set_transactions_unknown {
            SetTransactionState::Partial(HashMap::new())
        } else {
            SetTransactionState::Complete(self.set_transactions)
        };
        let file_stats_state = if self.is_incremental_safe {
            FileStatsState::Complete(FileStats {
                num_files: self.file_stats.net_files(),
                table_size_bytes: self.file_stats.net_bytes(),
                // The delta IS the full table histogram. Validate that all bins are non-negative
                // (a real table can't have negative file counts). If validation fails, drop the
                // histogram.
                file_size_histogram: self.file_stats.net_histogram.and_then(|delta| {
                    delta
                        .check_non_negative()
                        .inspect_err(|e| {
                            warn!("Non-negative file count check failed, dropping file size histogram: {e}");
                        })
                        .ok()
                }),
            })
        } else {
            FileStatsState::Indeterminate {
                unsupported_operation: self.unsupported_operation,
                invalid_file_stats: self.invalid_file_stats,
            }
        };
        Some(Crc {
            version,
            file_stats_state,
            protocol,
            metadata,
            domain_metadata_state,
            set_transaction_state,
            in_commit_timestamp_opt: self.in_commit_timestamp,
            num_deleted_records_opt: advance_total(
                "numDeletedRecordsOpt",
                Some(0),
                deletion_vector_stats.map(|stats| stats.net_deleted_records),
            ),
            num_deletion_vectors_opt: advance_total(
                "numDeletionVectorsOpt",
                Some(0),
                deletion_vector_stats.map(|stats| stats.net_deletion_vectors),
            ),
            deleted_record_counts_histogram_opt: advance_histogram(
                Some(&DeletedRecordCountsHistogram::empty()),
                deletion_vector_stats.as_ref(),
            ),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            last_manifest_commit_opt: self.last_manifest_commit,
            ..Default::default()
        })
    }

    /// The net deletion-vector change, or `None` when it is unknown. A delta that is not
    /// incremental-safe may count file actions wrongly (for example, re-adds of existing files),
    /// so its deletion-vector change is unknown too.
    fn deletion_vector_stats(&self) -> Option<DeletionVectorStatsDelta> {
        self.is_incremental_safe
            .then_some(self.file_stats.deletion_vector_stats)
            .flatten()
    }
}

/// Commit delta application for [`Crc`]. See the [module-level docs](self) for details.
impl Crc {
    /// Apply a commit delta and advance to `new_version`.
    ///
    /// - Protocol / metadata: replaced when present in the delta, kept otherwise.
    /// - ICT: unconditional replace; the delta carries ICT at `Y` (whether `Some` or `None`).
    /// - `lastManifestCommit`: unconditional replace, same as ICT.
    /// - Domain metadata: tombstones (`is_removed()`) drop the key from the base map; all others
    ///   upsert by domain. Set transactions: upsert by app_id. The `Complete`/`Partial` variant is
    ///   preserved in both cases, unless the delta marks the field unknown, which leaves an empty
    ///   `Partial`.
    /// - File stats: governed by the [`FileStatsState`] state machine.
    /// - Deletion-vector totals: each known total advances by the delta's net change. A total
    ///   becomes unknown when the base total or the delta's change is unknown.
    /// - A known counter that the delta would make negative (file count, table size, a
    ///   deletion-vector total, or a bin of either histogram) leaves the file statistics
    ///   indeterminate and the deletion-vector totals unknown, so the CRC is neither written nor
    ///   advanced further: the base and the commits disagree, for example on a remove of a file
    ///   that isn't in the table.
    pub(crate) fn apply(mut self, delta: CrcDelta, new_version: Version) -> Self {
        debug_assert!(
            new_version > self.version,
            "Crc::apply must advance version: self.version={}, new_version={}",
            self.version,
            new_version
        );
        let negative_counter = negative_counter(&self, &delta);
        let deletion_vector_stats = delta.deletion_vector_stats();
        // Protocol and metadata: replace if present.
        if let Some(p) = delta.protocol {
            self.protocol = p;
        }
        if let Some(m) = delta.metadata {
            self.metadata = m;
        }

        // Apply the delta onto the CRC's existing map: upsert each non-removed entry
        // (newest wins), drop each tombstone. The variant (Complete or Partial) stays the
        // same since a delta never changes whether the base was authoritative.
        // A delta that may miss changes leaves no entry known to be correct.
        if delta.domain_metadata_unknown {
            self.domain_metadata_state = DomainMetadataState::Partial(HashMap::new());
        }
        let map = match &mut self.domain_metadata_state {
            DomainMetadataState::Complete(m) | DomainMetadataState::Partial(m) => m,
        };
        if !delta.domain_metadata_unknown {
            merge_domain_metadata(map, delta.domain_metadata);
        }

        // Apply the delta onto the CRC's existing map: upsert each entry (newest wins).
        // The variant (Complete or Partial) stays the same since a delta never changes whether
        // the base was authoritative.
        if delta.set_transactions_unknown {
            self.set_transaction_state = SetTransactionState::Partial(HashMap::new());
        } else {
            let map = match &mut self.set_transaction_state {
                SetTransactionState::Complete(m) | SetTransactionState::Partial(m) => m,
            };
            map.extend(delta.set_transactions);
        }

        // In-commit timestamp at `Y` (end of the range). Unconditional replace; `None` is a
        // legal value (ICT disabled at `Y`).
        self.in_commit_timestamp_opt = delta.in_commit_timestamp;
        #[cfg(feature = "adaptive-metadata-in-dev")]
        {
            self.last_manifest_commit_opt = delta.last_manifest_commit;
        }

        self.num_deleted_records_opt = advance_total(
            "numDeletedRecordsOpt",
            self.num_deleted_records_opt,
            deletion_vector_stats.map(|stats| stats.net_deleted_records),
        );
        self.num_deletion_vectors_opt = advance_total(
            "numDeletionVectorsOpt",
            self.num_deletion_vectors_opt,
            deletion_vector_stats.map(|stats| stats.net_deletion_vectors),
        );
        self.deleted_record_counts_histogram_opt = advance_histogram(
            self.deleted_record_counts_histogram_opt.as_ref(),
            deletion_vector_stats.as_ref(),
        );

        self.file_stats_state = transition_file_stats(
            &self.file_stats_state,
            &delta.file_stats,
            delta.is_incremental_safe,
            delta.unsupported_operation,
            delta.invalid_file_stats,
        );
        if let Some(counter) = negative_counter {
            warn!("Discarding the incremental CRC at version {new_version}: {counter} is negative");
            self.file_stats_state = FileStatsState::Indeterminate {
                unsupported_operation: None,
                invalid_file_stats: Some(format!(
                    "{counter} is negative; a remove may name a file that isn't in the table"
                )),
            };
            self.num_deleted_records_opt = None;
            self.num_deletion_vectors_opt = None;
            self.deleted_record_counts_histogram_opt = None;
        }

        // These fields describe one exact table version and are not maintained by incremental
        // replay. Keeping them would make the advanced CRC expose stale state.
        self.txn_id = None;
        self.all_files = None;

        self.version = new_version;
        self
    }
}

/// Fold newest-wins domain-metadata entries (tombstones retained) onto `base`: a tombstone
/// (`is_removed()`) drops the domain, any other entry upserts it.
pub(crate) fn merge_domain_metadata(
    base: &mut HashMap<String, DomainMetadata>,
    entries: impl IntoIterator<Item = (String, DomainMetadata)>,
) {
    for (domain, dm) in entries {
        if dm.is_removed() {
            base.remove(&domain);
        } else {
            base.insert(domain, dm);
        }
    }
}

/// The first known counter of `base` that `delta` makes negative. Counters the delta doesn't
/// advance (an indeterminate base or an unsafe delta) and histograms over different bin
/// boundaries are skipped; overflow is handled where each counter advances.
fn negative_counter(base: &Crc, delta: &CrcDelta) -> Option<&'static str> {
    fn goes_negative(total: i64, net: i64) -> bool {
        total.checked_add(net).is_some_and(|total| total < 0)
    }
    fn any_bin_goes_negative(bins: &[i64], net: &[i64]) -> bool {
        bins.iter()
            .zip(net)
            .any(|(bin, net)| goes_negative(*bin, *net))
    }
    if !delta.is_incremental_safe {
        return None;
    }
    let file_stats = &delta.file_stats;
    if let FileStatsState::Complete(stats) = &base.file_stats_state {
        if goes_negative(stats.num_files, file_stats.net_files()) {
            return Some("numFiles");
        }
        if goes_negative(stats.table_size_bytes, file_stats.net_bytes()) {
            return Some("tableSizeBytes");
        }
        if let (Some(histogram), Some(net)) =
            (&stats.file_size_histogram, &file_stats.net_histogram)
            && histogram.sorted_bin_boundaries == net.sorted_bin_boundaries
            && (any_bin_goes_negative(&histogram.file_counts, &net.file_counts)
                || any_bin_goes_negative(&histogram.total_bytes, &net.total_bytes))
        {
            return Some("fileSizeHistogram");
        }
    }
    let dv = delta.deletion_vector_stats()?;
    if base
        .num_deletion_vectors_opt
        .is_some_and(|total| goes_negative(total, dv.net_deletion_vectors))
    {
        return Some("numDeletionVectors");
    }
    if base
        .num_deleted_records_opt
        .is_some_and(|total| goes_negative(total, dv.net_deleted_records))
    {
        return Some("numDeletedRecords");
    }
    base.deleted_record_counts_histogram_opt
        .as_ref()
        .filter(|histogram| {
            any_bin_goes_negative(&histogram.deleted_record_counts, &dv.net_histogram)
        })
        .map(|_| "deletedRecordCountsHistogram")
}

/// Advance a known non-negative CRC total by `net`. Returns `None` when either input is unknown,
/// or when the result overflows or is negative, which means the base and delta disagree.
fn advance_total(name: &str, base: Option<i64>, net: Option<i64>) -> Option<i64> {
    let total = base?.checked_add(net?);
    if total.is_none_or(|total| total < 0) {
        warn!("Dropping {name}: base {base:?} plus net change {net:?} is not a valid total");
        return None;
    }
    total
}

/// Advance a known deleted-record histogram by the delta's per-bin net change. Returns `None` when
/// either input is unknown, or when a bin overflows or becomes negative.
fn advance_histogram(
    base: Option<&DeletedRecordCountsHistogram>,
    delta: Option<&DeletionVectorStatsDelta>,
) -> Option<DeletedRecordCountsHistogram> {
    let (base, delta) = (base?, delta?);
    let counts = base
        .deleted_record_counts
        .iter()
        .zip(delta.net_histogram)
        .map(|(count, change)| count.checked_add(change).filter(|count| *count >= 0))
        .collect::<Option<Vec<_>>>();
    match counts.map(DeletedRecordCountsHistogram::try_new) {
        Some(Ok(histogram)) => Some(histogram),
        _ => {
            warn!("Dropping deletedRecordCountsHistogramOpt: the net change makes it invalid");
            None
        }
    }
}

/// Compute the next [`FileStatsState`] given the current state and an incoming delta.
///
/// See [`FileStatsState`] for the full transition table.
fn transition_file_stats(
    current: &FileStatsState,
    delta: &FileStatsDelta,
    is_incremental_safe: bool,
    unsupported_operation: Option<String>,
    invalid_file_stats: Option<String>,
) -> FileStatsState {
    match current {
        // Indeterminate is terminal in incremental replay. A future full add/remove dedup
        // pass could recover Complete.
        FileStatsState::Indeterminate { .. } => current.clone(),
        // A non-incremental delta makes incremental tracking impossible; a full
        // reconciliation can recover.
        _ if !is_incremental_safe => FileStatsState::Indeterminate {
            unsupported_operation,
            invalid_file_stats,
        },
        FileStatsState::Complete(stats) => {
            // Negative results are caught by `negative_counter` in `Crc::apply`.
            let (Some(num_files), Some(table_size_bytes)) = (
                stats.num_files.checked_add(delta.net_files()),
                stats.table_size_bytes.checked_add(delta.net_bytes()),
            ) else {
                return FileStatsState::Indeterminate {
                    unsupported_operation: None,
                    invalid_file_stats: Some("the table's file statistics overflow".to_owned()),
                };
            };
            FileStatsState::Complete(FileStats {
                num_files,
                table_size_bytes,
                // Histogram: per-bin merge; drop on failure. See `merge_histogram`.
                file_size_histogram: merge_histogram(
                    stats.file_size_histogram.as_ref(),
                    delta.net_histogram.as_ref(),
                ),
            })
        }
    }
}

/// Merge a base histogram with a delta histogram. Returns `Some(merged)` only when both are
/// present and [`FileSizeHistogram::try_apply_delta`] succeeds; otherwise returns `None`.
/// `try_apply_delta` fails on boundary mismatch, per-bin overflow, or negative per-bin sums.
fn merge_histogram(
    base: Option<&FileSizeHistogram>,
    delta: Option<&FileSizeHistogram>,
) -> Option<FileSizeHistogram> {
    match (base, delta) {
        (Some(base_hist), Some(delta_hist)) => match base_hist.try_apply_delta(delta_hist) {
            Ok(merged) => Some(merged),
            Err(e) => {
                warn!("Histogram merge failed, dropping file size histogram: {e}");
                None
            }
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use rstest::rstest;

    use super::*;
    use crate::actions::{Add, DomainMetadata, Metadata, Protocol};
    use crate::crc::{
        DeletedRecordCountsHistogram, FileSizeHistogram, SetTransactionState,
        is_incremental_safe_operation,
    };
    use crate::table_features::TableFeature;

    fn base_crc() -> Crc {
        Crc {
            file_stats_state: FileStatsState::Complete(FileStats {
                num_files: 10,
                table_size_bytes: 1000,
                file_size_histogram: None,
            }),
            ..Default::default()
        }
    }

    fn dm_entry(domain: &str, config: &str) -> (String, DomainMetadata) {
        (
            domain.to_string(),
            DomainMetadata::new(domain.to_string(), config.to_string()),
        )
    }

    fn dm_remove_entry(domain: &str, config: &str) -> (String, DomainMetadata) {
        (
            domain.to_string(),
            DomainMetadata::remove(domain.to_string(), config.to_string()),
        )
    }

    fn txn_entry(
        app_id: &str,
        version: i64,
        last_updated: Option<i64>,
    ) -> (String, SetTransaction) {
        (
            app_id.to_string(),
            SetTransaction::new(app_id.to_string(), version, last_updated),
        )
    }

    fn seed_dm_map() -> HashMap<String, DomainMetadata> {
        HashMap::from([dm_entry("keep", "old"), dm_entry("drop", "x")])
    }

    fn add_files_delta(add_files: u64, add_bytes: u64) -> CrcDelta {
        CrcDelta {
            file_stats: FileStatsDelta {
                gross_add_files: add_files,
                gross_add_bytes: add_bytes,
                ..Default::default()
            },
            is_incremental_safe: true,
            ..Default::default()
        }
    }

    fn remove_files_delta(remove_files: u64, remove_bytes: u64) -> CrcDelta {
        CrcDelta {
            file_stats: FileStatsDelta {
                gross_remove_files: remove_files,
                gross_remove_bytes: remove_bytes,
                ..Default::default()
            },
            is_incremental_safe: true,
            ..Default::default()
        }
    }

    // ===== is_incremental_safe tests =====

    #[test]
    fn test_incremental_safe_operations() {
        for op in [
            "WRITE",
            "STREAMING UPDATE",
            "MERGE",
            "UPDATE",
            "DELETE",
            "OPTIMIZE",
            "REORG",
            "CREATE TABLE",
            "REPLACE TABLE",
            "CREATE TABLE AS SELECT",
            "REPLACE TABLE AS SELECT",
            "CREATE OR REPLACE TABLE AS SELECT",
            "ADD COLUMNS",
            "COMPUTE STATS",
            "Deletion Vector Tombstones",
        ] {
            assert!(
                is_incremental_safe_operation(op),
                "{op} should be incremental-safe"
            );
        }
    }

    #[test]
    fn test_non_incremental_safe_operations() {
        assert!(!is_incremental_safe_operation("ANALYZE STATS"));
        assert!(!is_incremental_safe_operation("UNKNOWN"));
        assert!(!is_incremental_safe_operation("Manual Update"));
    }

    // ===== Crc deserialized from CRC file (default state) =====

    #[test]
    fn test_deserialized_crc_has_complete_stats() {
        let crc = base_crc();
        let stats = crc.file_stats().unwrap();
        assert!(crc.file_stats_state.is_complete());
        assert_eq!(stats.num_files(), 10);
        assert_eq!(stats.table_size_bytes(), 1000);
    }

    // ===== Crc::apply tests =====

    #[test]
    fn test_apply_updates_file_stats() {
        let crc = base_crc().apply(add_files_delta(3, 600), 1);
        let stats = crc.file_stats().unwrap();
        assert_eq!(stats.num_files(), 13); // 10 + 3
        assert_eq!(stats.table_size_bytes(), 1600); // 1000 + 600
        assert!(crc.file_stats_state.is_complete());
        assert_eq!(crc.version, 1);
    }

    #[test]
    fn test_apply_drops_version_specific_extended_fields() {
        let crc = Crc {
            txn_id: Some("txn".to_string()),
            all_files: Some(vec![Add::default()]),
            deleted_record_counts_histogram_opt: Some(
                DeletedRecordCountsHistogram::try_new(vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0]).unwrap(),
            ),
            ..base_crc()
        }
        .apply(CrcDelta::default(), 1);

        assert_eq!(crc.txn_id, None);
        assert_eq!(crc.all_files, None);
        assert_eq!(crc.deleted_record_counts_histogram_opt, None);
    }

    /// A delta whose only change is the given net `(deletion vectors, deleted records)`, or an
    /// unknown change for `None`.
    fn deletion_vector_delta(change: Option<(i64, i64)>, is_incremental_safe: bool) -> CrcDelta {
        CrcDelta {
            file_stats: FileStatsDelta {
                deletion_vector_stats: change.map(|(net_deletion_vectors, net_deleted_records)| {
                    DeletionVectorStatsDelta {
                        net_deletion_vectors,
                        net_deleted_records,
                        ..Default::default()
                    }
                }),
                ..Default::default()
            },
            is_incremental_safe,
            ..Default::default()
        }
    }

    fn deletion_vector_totals(crc: &Crc) -> (Option<i64>, Option<i64>) {
        (crc.num_deletion_vectors_opt, crc.num_deleted_records_opt)
    }

    #[rstest]
    #[case::no_change_keeps_totals(Some(2), Some(10), Some((0, 0)), true, (Some(2), Some(10)))]
    #[case::known_zero_stays_zero(Some(0), Some(0), Some((0, 0)), true, (Some(0), Some(0)))]
    #[case::adds_deletion_vector(Some(2), Some(10), Some((1, 5)), true, (Some(3), Some(15)))]
    #[case::removes_deletion_vector(Some(2), Some(10), Some((-1, -4)), true, (Some(1), Some(6)))]
    #[case::replaces_deletion_vector(Some(2), Some(10), Some((0, 3)), true, (Some(2), Some(13)))]
    #[case::removes_last_deletion_vector(Some(1), Some(4), Some((-1, -4)), true, (Some(0), Some(0)))]
    #[case::missing_baseline_stays_unknown(None, None, Some((1, 5)), true, (None, None))]
    #[case::unpaired_baseline(Some(2), None, Some((1, 5)), true, (Some(3), None))]
    #[case::unknown_change(Some(2), Some(10), None, true, (None, None))]
    #[case::unsafe_delta(Some(2), Some(10), Some((0, 0)), false, (None, None))]
    #[case::negative_total(Some(1), Some(4), Some((-2, -5)), true, (None, None))]
    #[case::overflow(Some(1), Some(i64::MAX), Some((0, 1)), true, (Some(1), None))]
    fn apply_advances_deletion_vector_totals(
        #[case] base_deletion_vectors: Option<i64>,
        #[case] base_deleted_records: Option<i64>,
        #[case] change: Option<(i64, i64)>,
        #[case] is_incremental_safe: bool,
        #[case] expected: (Option<i64>, Option<i64>),
    ) {
        let crc = Crc {
            num_deletion_vectors_opt: base_deletion_vectors,
            num_deleted_records_opt: base_deleted_records,
            ..base_crc()
        }
        .apply(deletion_vector_delta(change, is_incremental_safe), 1);
        assert_eq!(deletion_vector_totals(&crc), expected);
    }

    fn histogram(counts: &[i64]) -> DeletedRecordCountsHistogram {
        let mut bins = vec![0; DeletedRecordCountsHistogram::BIN_BOUNDARIES.len()];
        bins[..counts.len()].copy_from_slice(counts);
        DeletedRecordCountsHistogram::try_new(bins).unwrap()
    }

    #[rstest]
    #[case::moves_files_between_bins(Some(&[3, 1][..]), Some(&[-1, 1][..]), true, Some(&[2, 2][..]))]
    #[case::no_change(Some(&[3, 1][..]), Some(&[][..]), true, Some(&[3, 1][..]))]
    #[case::missing_baseline_stays_unknown(None, Some(&[1][..]), true, None)]
    #[case::unknown_change(Some(&[3, 1][..]), None, true, None)]
    #[case::unsafe_delta(Some(&[3, 1][..]), Some(&[][..]), false, None)]
    #[case::negative_bin(Some(&[1][..]), Some(&[-2][..]), true, None)]
    fn apply_advances_deleted_record_histogram(
        #[case] base: Option<&[i64]>,
        #[case] change: Option<&[i64]>,
        #[case] is_incremental_safe: bool,
        #[case] expected: Option<&[i64]>,
    ) {
        let mut delta = deletion_vector_delta(change.map(|_| (0, 0)), is_incremental_safe);
        if let (Some(stats), Some(change)) =
            (delta.file_stats.deletion_vector_stats.as_mut(), change)
        {
            stats.net_histogram[..change.len()].copy_from_slice(change);
        }
        let crc = Crc {
            num_deletion_vectors_opt: Some(1),
            num_deleted_records_opt: Some(1),
            deleted_record_counts_histogram_opt: base.map(histogram),
            ..base_crc()
        }
        .apply(delta, 1);
        assert_eq!(
            crc.deleted_record_counts_histogram_opt,
            expected.map(histogram)
        );
    }

    #[rstest]
    #[case::known(Some((2, 10)), true, true, (Some(2), Some(10)))]
    #[case::known_zero(Some((0, 0)), true, true, (Some(0), Some(0)))]
    #[case::unknown(None, true, true, (None, None))]
    #[case::unsafe_delta(Some((2, 10)), false, true, (None, None))]
    #[case::negative(Some((-1, -3)), true, true, (None, None))]
    #[case::deletion_vectors_not_enabled(Some((2, 10)), true, false, (None, None))]
    fn into_complete_crc_derives_deletion_vector_totals(
        #[case] change: Option<(i64, i64)>,
        #[case] is_incremental_safe: bool,
        #[case] deletion_vectors_enabled: bool,
        #[case] expected: (Option<i64>, Option<i64>),
    ) {
        let dv = vec![TableFeature::DeletionVectors];
        let configuration = HashMap::from([(
            "delta.enableDeletionVectors".to_string(),
            deletion_vectors_enabled.to_string(),
        )]);
        let delta = CrcDelta {
            protocol: Some(Protocol::new_unchecked(3, 7, Some(dv.clone()), Some(dv))),
            metadata: Some(Metadata::new_unchecked(
                "id",
                None,
                None,
                Default::default(),
                "",
                vec![],
                None,
                configuration,
            )),
            ..deletion_vector_delta(change, is_incremental_safe)
        };
        let crc = delta.into_complete_crc(0).unwrap();
        assert_eq!(deletion_vector_totals(&crc), expected);
        // The histogram is checked separately from the totals; a zero change leaves it empty.
        assert_eq!(
            crc.deleted_record_counts_histogram_opt.is_some(),
            change.is_some() && is_incremental_safe && deletion_vectors_enabled
        );
    }

    /// Applies multiple commit deltas sequentially.
    #[test]
    fn test_apply_multiple_deltas() {
        let crc = base_crc()
            .apply(add_files_delta(3, 600), 1)
            .apply(remove_files_delta(2, 400), 2);
        let stats = crc.file_stats().unwrap();
        assert_eq!(stats.num_files(), 11); // 10 + 3 - 2
        assert_eq!(stats.table_size_bytes(), 1200); // 1000 + 600 - 400
        assert!(crc.file_stats_state.is_complete());
        assert_eq!(crc.version, 2);
    }

    /// A total that overflows leaves the file statistics indeterminate instead of wrapping.
    #[test]
    fn apply_with_overflowing_totals_makes_file_stats_indeterminate() {
        let mut crc = base_crc();
        crc.file_stats_state = FileStatsState::Complete(FileStats {
            num_files: 1,
            table_size_bytes: i64::MAX,
            file_size_histogram: None,
        });
        let crc = crc.apply(add_files_delta(1, 1), 1);
        assert_eq!(
            crc.file_stats_state,
            FileStatsState::Indeterminate {
                unsupported_operation: None,
                invalid_file_stats: Some("the table's file statistics overflow".to_owned()),
            }
        );
    }

    fn negative_counter_stats(counter: &str) -> FileStatsState {
        FileStatsState::Indeterminate {
            unsupported_operation: None,
            invalid_file_stats: Some(format!(
                "{counter} is negative; a remove may name a file that isn't in the table"
            )),
        }
    }

    /// A counter that a delta would make negative discards the file and deletion-vector
    /// statistics instead of writing a negative or dropping only that field.
    #[rstest]
    #[case::num_files(base_crc(), remove_files_delta(11, 100), "numFiles")]
    #[case::table_size_bytes(base_crc(), remove_files_delta(1, 1001), "tableSizeBytes")]
    #[case::file_size_histogram_bin(
        base_crc_with_histogram(&[100, 10_000]),
        write_delta_with_histograms(&[], &[200, 200]),
        "fileSizeHistogram"
    )]
    #[case::deletion_vectors(base_crc(), deletion_vector_delta(Some((-2, 0)), true), "numDeletionVectors")]
    #[case::deleted_records(base_crc(), deletion_vector_delta(Some((0, -5)), true), "numDeletedRecords")]
    fn apply_with_negative_counter_makes_file_stats_indeterminate(
        #[case] base: Crc,
        #[case] delta: CrcDelta,
        #[case] counter: &str,
    ) {
        let crc = Crc {
            num_deletion_vectors_opt: Some(1),
            num_deleted_records_opt: Some(4),
            deleted_record_counts_histogram_opt: Some(histogram(&[1])),
            ..base
        }
        .apply(delta, 1);
        assert_eq!(crc.file_stats_state, negative_counter_stats(counter));
        assert_eq!(deletion_vector_totals(&crc), (None, None));
        assert_eq!(crc.deleted_record_counts_histogram_opt, None);
    }

    #[test]
    fn apply_with_negative_deleted_record_bin_makes_file_stats_indeterminate() {
        let mut delta = deletion_vector_delta(Some((0, 0)), true);
        if let Some(stats) = delta.file_stats.deletion_vector_stats.as_mut() {
            stats.net_histogram[0] = -2;
        }
        let crc = Crc {
            num_deletion_vectors_opt: Some(1),
            num_deleted_records_opt: Some(1),
            deleted_record_counts_histogram_opt: Some(histogram(&[1])),
            ..base_crc()
        }
        .apply(delta, 1);
        assert_eq!(
            crc.file_stats_state,
            negative_counter_stats("deletedRecordCountsHistogram")
        );
    }

    /// Counters that the base doesn't know can't go negative, and an unsafe delta is already
    /// indeterminate for its own reason.
    #[test]
    fn apply_ignores_negative_changes_to_unknown_counters() {
        let crc = base_crc().apply(deletion_vector_delta(Some((-2, -5)), true), 1);
        assert!(crc.file_stats_state.is_complete());
        let unsafe_change = CrcDelta {
            is_incremental_safe: false,
            invalid_file_stats: Some("a remove has no size".to_owned()),
            ..remove_files_delta(11, 100)
        };
        assert_eq!(
            base_crc().apply(unsafe_change, 1).file_stats_state,
            FileStatsState::Indeterminate {
                unsupported_operation: None,
                invalid_file_stats: Some("a remove has no size".to_owned()),
            }
        );
    }

    #[test]
    fn test_apply_not_incremental_safe_transitions_to_indeterminate() {
        let unsafe_change = CrcDelta {
            is_incremental_safe: false,
            ..add_files_delta(1, 100)
        };
        let crc = base_crc().apply(unsafe_change, 1);
        assert!(crc.file_stats_state.is_indeterminate());
    }

    #[rstest]
    #[case::num_files_overflow(add_files_delta(i64::MAX as u64, 0))]
    #[case::table_size_bytes_overflow(add_files_delta(0, i64::MAX as u64))]
    fn test_apply_overflow_transitions_to_indeterminate(#[case] delta: CrcDelta) {
        let crc = base_crc().apply(delta, 1);
        assert_eq!(
            crc.file_stats_state,
            FileStatsState::Indeterminate {
                unsupported_operation: None,
                invalid_file_stats: None,
            }
        );
    }

    #[rstest]
    fn test_indeterminate_stays_indeterminate(
        #[values(None, Some("UNKNOWN"))] unsupported_operation: Option<&str>,
    ) {
        let unsafe_change = CrcDelta {
            is_incremental_safe: false,
            unsupported_operation: unsupported_operation.map(str::to_owned),
            ..add_files_delta(1, 100)
        };
        let expected = FileStatsState::Indeterminate {
            unsupported_operation: unsupported_operation.map(str::to_owned),
            invalid_file_stats: None,
        };
        let crc = base_crc().apply(unsafe_change, 1);
        assert_eq!(crc.file_stats_state, expected);

        // Subsequent safe op doesn't recover the state. Version still advances.
        let crc = crc.apply(add_files_delta(5, 500), 2);
        assert!(crc.file_stats_state.is_indeterminate());
        assert_eq!(crc.version, 2);
        assert_eq!(crc.file_stats_state, expected);

        let crc = crc.apply(
            CrcDelta {
                unsupported_operation: Some("ANOTHER UNKNOWN".to_string()),
                ..CrcDelta::default()
            },
            3,
        );
        assert_eq!(crc.file_stats_state, expected);
    }

    // ===== apply: non-file-stats field updates =====

    #[test]
    fn test_apply_replaces_protocol() {
        let new_protocol = Protocol::try_new(
            2,
            5,
            None::<Vec<crate::table_features::TableFeature>>,
            None::<Vec<crate::table_features::TableFeature>>,
        )
        .unwrap();
        let delta = CrcDelta {
            protocol: Some(new_protocol.clone()),
            ..add_files_delta(0, 0)
        };
        let crc = base_crc().apply(delta, 1);
        assert_eq!(crc.protocol, new_protocol);
        assert_eq!(crc.metadata, Metadata::default()); // unchanged
    }

    /// A delta carrying an upsert, an insert, and a tombstone exercises every apply
    /// semantic for domain metadata. Applied to either `Complete` or `Partial`, the map
    /// updates correctly and the variant is preserved.
    #[rstest]
    #[case::complete(DomainMetadataState::Complete(seed_dm_map()))]
    #[case::partial(DomainMetadataState::Partial(seed_dm_map()))]
    fn test_apply_dm_upserts_inserts_and_removes(#[case] base: DomainMetadataState) {
        let was_complete = matches!(base, DomainMetadataState::Complete(_));
        let delta = CrcDelta {
            domain_metadata: HashMap::from([
                dm_entry("keep", "new"),
                dm_entry("add", "y"),
                dm_remove_entry("drop", "x"),
            ]),
            ..add_files_delta(0, 0)
        };
        let crc = Crc {
            domain_metadata_state: base,
            ..base_crc()
        }
        .apply(delta, 1);

        // Bind the inner map AND panic if the variant flipped during apply.
        let map = match &crc.domain_metadata_state {
            DomainMetadataState::Complete(m) if was_complete => m,
            DomainMetadataState::Partial(m) if !was_complete => m,
            other => panic!("variant changed unexpectedly: {other:?}"),
        };
        assert_eq!(map.len(), 2);
        assert_eq!(map["keep"].configuration(), "new");
        assert_eq!(map["add"].configuration(), "y");
        assert!(!map.contains_key("drop"));
    }

    #[test]
    fn test_apply_replaces_in_commit_timestamp() {
        let delta = CrcDelta {
            in_commit_timestamp: Some(9999),
            ..add_files_delta(0, 0)
        };
        let crc = base_crc().apply(delta, 1);
        assert_eq!(crc.in_commit_timestamp_opt, Some(9999));
    }

    #[test]
    fn test_apply_clears_in_commit_timestamp_when_delta_is_none() {
        let delta = CrcDelta {
            in_commit_timestamp: None,
            ..add_files_delta(0, 0)
        };
        let crc = Crc {
            in_commit_timestamp_opt: Some(1000),
            ..base_crc()
        }
        .apply(delta, 1);
        assert_eq!(crc.in_commit_timestamp_opt, None);
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest]
    fn test_apply_replaces_last_manifest_commit(
        #[values(None, Some((2, 1)))] base: Option<(i64, i64)>,
        #[values(None, Some((5, 5)))] delta: Option<(i64, i64)>,
    ) {
        let to_lmc = |pair: Option<(i64, i64)>| {
            pair.map(|(version, content_root)| {
                LastManifestCommit::new(version, content_root).unwrap()
            })
        };
        let delta = CrcDelta {
            last_manifest_commit: to_lmc(delta),
            ..add_files_delta(0, 0)
        };
        let crc = Crc {
            last_manifest_commit_opt: to_lmc(base),
            ..base_crc()
        }
        .apply(delta.clone(), 1);
        assert_eq!(crc.last_manifest_commit_opt, delta.last_manifest_commit);
    }

    // ===== CrcDelta::into_complete_crc tests =====

    fn test_protocol() -> Protocol {
        Protocol::try_new(
            1,
            2,
            None::<Vec<crate::table_features::TableFeature>>,
            None::<Vec<crate::table_features::TableFeature>>,
        )
        .unwrap()
    }

    #[test]
    fn test_into_complete_crc_with_protocol_and_metadata() {
        let protocol = test_protocol();
        let metadata = Metadata::default();
        let delta = CrcDelta {
            protocol: Some(protocol.clone()),
            metadata: Some(metadata.clone()),
            ..add_files_delta(5, 1000)
        };
        let crc = delta.into_complete_crc(0).unwrap();
        let stats = crc.file_stats().unwrap();
        assert_eq!(crc.version, 0);
        assert_eq!(crc.protocol, protocol);
        assert_eq!(crc.metadata, metadata);
        assert_eq!(stats.num_files(), 5);
        assert_eq!(stats.table_size_bytes(), 1000);
        assert!(crc.file_stats_state.is_complete());
        assert_eq!(
            crc.domain_metadata_state,
            DomainMetadataState::Complete(HashMap::new())
        );
        assert_eq!(
            crc.set_transaction_state,
            SetTransactionState::Complete(HashMap::new())
        );
        assert_eq!(crc.in_commit_timestamp_opt, None);
    }

    #[test]
    fn test_into_complete_crc_returns_none_without_protocol() {
        let delta = CrcDelta {
            metadata: Some(Metadata::default()),
            ..add_files_delta(5, 1000)
        };
        assert!(delta.into_complete_crc(0).is_none());
    }

    #[test]
    fn test_into_complete_crc_returns_none_without_metadata() {
        let delta = CrcDelta {
            protocol: Some(test_protocol()),
            ..add_files_delta(5, 1000)
        };
        assert!(delta.into_complete_crc(0).is_none());
    }

    #[test]
    fn test_into_complete_crc_with_domain_metadata() {
        let dm = DomainMetadata::new("my.domain".to_string(), "config1".to_string());
        let delta = CrcDelta {
            protocol: Some(test_protocol()),
            metadata: Some(Metadata::default()),
            domain_metadata: HashMap::from([("my.domain".to_string(), dm)]),
            ..add_files_delta(0, 0)
        };
        let crc = delta.into_complete_crc(0).unwrap();
        let map = crc.domain_metadata_state.expect_complete();
        assert_eq!(map.len(), 1);
        assert_eq!(map["my.domain"].configuration(), "config1");
    }

    #[test]
    fn test_into_complete_crc_with_in_commit_timestamp() {
        let delta = CrcDelta {
            protocol: Some(test_protocol()),
            metadata: Some(Metadata::default()),
            in_commit_timestamp: Some(12345),
            ..add_files_delta(0, 0)
        };
        let crc = delta.into_complete_crc(0).unwrap();
        assert_eq!(crc.in_commit_timestamp_opt, Some(12345));
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn test_into_complete_crc_with_last_manifest_commit() {
        let last_manifest_commit = Some(LastManifestCommit::new(3, 2).unwrap());
        let delta = CrcDelta {
            protocol: Some(test_protocol()),
            metadata: Some(Metadata::default()),
            last_manifest_commit: last_manifest_commit.clone(),
            ..add_files_delta(0, 0)
        };
        let crc = delta.into_complete_crc(0).unwrap();
        assert_eq!(crc.last_manifest_commit_opt, last_manifest_commit);
    }

    #[test]
    fn into_complete_crc_at_nonzero_version_keeps_complete_stats() {
        let delta = CrcDelta {
            protocol: Some(test_protocol()),
            metadata: Some(Metadata::default()),
            ..add_files_delta(5, 1000)
        };
        let crc = delta.into_complete_crc(7).unwrap();
        assert_eq!(crc.version, 7);
        assert_eq!(crc.file_stats().unwrap().num_files(), 5);
    }

    #[rstest]
    fn into_complete_crc_with_unsafe_delta_is_indeterminate(
        #[values(None, Some("UNKNOWN"))] unsupported_operation: Option<&str>,
    ) {
        let delta = CrcDelta {
            protocol: Some(test_protocol()),
            metadata: Some(Metadata::default()),
            is_incremental_safe: false,
            unsupported_operation: unsupported_operation.map(str::to_owned),
            ..add_files_delta(5, 1000)
        };
        let crc = delta.into_complete_crc(7).unwrap();
        assert_eq!(crc.version, 7);
        assert_eq!(
            crc.file_stats_state,
            FileStatsState::Indeterminate {
                unsupported_operation: unsupported_operation.map(str::to_owned),
                invalid_file_stats: None,
            }
        );
    }

    // ===== apply: set transaction tests =====

    fn seed_txn_map() -> HashMap<String, SetTransaction> {
        HashMap::from([txn_entry("existing", 1, Some(1000))])
    }

    /// A delta carrying both an upsert and a new entry exercises all the apply semantics for
    /// set transactions (SetTransaction has no tombstone). Applied to either `Complete` or
    /// `Partial`, the map updates correctly and the variant is preserved.
    #[rstest]
    #[case::complete(SetTransactionState::Complete(seed_txn_map()))]
    #[case::partial(SetTransactionState::Partial(seed_txn_map()))]
    fn test_apply_upserts_and_inserts_set_transactions(#[case] base: SetTransactionState) {
        let was_complete = matches!(base, SetTransactionState::Complete(_));
        let delta = CrcDelta {
            set_transactions: HashMap::from([
                txn_entry("existing", 2, Some(2000)),
                txn_entry("new", 1, Some(1500)),
            ]),
            ..add_files_delta(0, 0)
        };
        let crc = Crc {
            set_transaction_state: base,
            ..base_crc()
        }
        .apply(delta, 1);

        let map = match &crc.set_transaction_state {
            SetTransactionState::Complete(m) if was_complete => m,
            SetTransactionState::Partial(m) if !was_complete => m,
            other => panic!("variant changed unexpectedly: {other:?}"),
        };
        assert_eq!(map.len(), 2);
        assert_eq!(map["existing"].version, 2);
        assert_eq!(map["existing"].last_updated, Some(2000));
        assert_eq!(map["new"].version, 1);
    }

    // ===== into_complete_crc: set transaction tests =====

    #[test]
    fn test_into_complete_crc_with_set_transactions() {
        let txn = SetTransaction::new("my-app".to_string(), 5, Some(3000));
        let delta = CrcDelta {
            protocol: Some(test_protocol()),
            metadata: Some(Metadata::default()),
            set_transactions: HashMap::from([("my-app".to_string(), txn)]),
            ..add_files_delta(0, 0)
        };
        let crc = delta.into_complete_crc(0).unwrap();
        let map = crc.set_transaction_state.expect_complete();
        assert_eq!(map.len(), 1);
        assert_eq!(map["my-app"].version, 5);
        assert_eq!(map["my-app"].last_updated, Some(3000));
    }

    // ===== Histogram tests =====

    /// Helper: creates a default-boundary histogram populated with the given file sizes.
    fn histogram_from_sizes(sizes: &[i64]) -> FileSizeHistogram {
        let mut hist = FileSizeHistogram::create_default();
        for &size in sizes {
            hist.insert(size).unwrap();
        }
        hist
    }

    /// Helper: creates a CRC with a histogram containing the given file sizes.
    fn base_crc_with_histogram(file_sizes: &[i64]) -> Crc {
        let hist = histogram_from_sizes(file_sizes);
        Crc {
            file_stats_state: FileStatsState::Complete(FileStats {
                num_files: file_sizes.len() as i64,
                table_size_bytes: file_sizes.iter().sum(),
                file_size_histogram: Some(hist),
            }),
            ..Default::default()
        }
    }

    /// Helper: creates a CrcDelta with a delta histogram built from adds and removes.
    fn write_delta_with_histograms(add_sizes: &[i64], remove_sizes: &[i64]) -> CrcDelta {
        let mut hist = FileSizeHistogram::create_default();
        for &s in add_sizes {
            hist.insert(s).unwrap();
        }
        for &s in remove_sizes {
            hist.remove(s).unwrap();
        }
        CrcDelta {
            file_stats: FileStatsDelta {
                gross_add_files: add_sizes.len() as u64,
                gross_remove_files: remove_sizes.len() as u64,
                gross_add_bytes: add_sizes.iter().sum::<i64>() as u64,
                gross_remove_bytes: remove_sizes.iter().sum::<i64>() as u64,
                net_histogram: Some(hist),
                ..Default::default()
            },
            is_incremental_safe: true,
            ..Default::default()
        }
    }

    /// Histogram bins used in tests (default boundaries):
    ///   Bin 0: [0, 8KB)     -- e.g. 100, 200, 300, 500
    ///   Bin 1: [8KB, 16KB)  -- e.g. 10_000
    ///   Bin 2: [16KB, 32KB) -- e.g. 20_000
    ///   Bin 10: [4MB, 8MB)  -- e.g. 5_000_000
    #[rstest]
    #[case::single_bin(&[100, 200, 300], &[500], &[200], &[(0, 3, 900)])]
    #[case::adds_only(&[100], &[200, 300], &[], &[(0, 3, 600)])]
    #[case::removes_only(&[100, 200, 300], &[], &[100, 200], &[(0, 1, 300)])]
    #[case::empty_delta(&[100, 10_000], &[], &[], &[(0, 1, 100), (1, 1, 10_000)])]
    #[case::multi_bin(
        &[100, 10_000, 20_000],
        &[200, 10_500],
        &[100, 20_000],
        &[(0, 1, 200), (1, 2, 20_500), (2, 0, 0)]
    )]
    #[case::large_files(
        &[100, 5_000_000],
        &[10_000, 5_500_000],
        &[100],
        &[(0, 0, 0), (1, 1, 10_000), (10, 2, 10_500_000)]
    )]
    fn apply_merges_histogram(
        #[case] base: &[i64],
        #[case] add: &[i64],
        #[case] remove: &[i64],
        #[case] expected_bins: &[(usize, i64, i64)],
    ) {
        let delta = write_delta_with_histograms(add, remove);
        let crc = base_crc_with_histogram(base).apply(delta, 1);

        let stats = crc.file_stats().unwrap();
        let hist = stats.file_size_histogram().unwrap();
        for &(bin, count, bytes) in expected_bins {
            assert_eq!(hist.file_counts[bin], count, "file_counts[{bin}]");
            assert_eq!(hist.total_bytes[bin], bytes, "total_bytes[{bin}]");
        }
    }

    #[rstest]
    #[case::base_none_delta_none(None)]
    #[case::base_some_delta_none(Some(vec![100i64, 200]))]
    fn apply_drops_histogram_when_delta_missing_histogram(#[case] base_files: Option<Vec<i64>>) {
        let base = match &base_files {
            Some(sizes) => base_crc_with_histogram(sizes),
            None => base_crc(),
        };
        let delta = CrcDelta {
            file_stats: FileStatsDelta {
                gross_add_files: 1,
                gross_add_bytes: 100,
                net_histogram: None,
                ..Default::default()
            },
            is_incremental_safe: true,
            ..Default::default()
        };
        let crc = base.apply(delta, 1);
        let stats = crc.file_stats().unwrap();
        assert!(
            stats.file_size_histogram().is_none(),
            "histogram should be None when delta doesn't provide a histogram"
        );
    }

    #[test]
    fn apply_drops_histogram_on_indeterminate() {
        let unsafe_delta = CrcDelta {
            is_incremental_safe: false,
            ..add_files_delta(1, 100)
        };
        let crc = base_crc_with_histogram(&[100, 200]).apply(unsafe_delta, 1);
        // Indeterminate has no histogram field; the histogram data is gone.
        assert!(crc.file_stats_state.is_indeterminate());
        assert!(crc.file_stats().is_none());
    }

    #[test]
    fn into_complete_crc_includes_histogram() {
        let delta_hist = histogram_from_sizes(&[500, 1000]);
        let delta = CrcDelta {
            protocol: Some(test_protocol()),
            metadata: Some(Metadata::default()),
            file_stats: FileStatsDelta {
                gross_add_files: 2,
                gross_add_bytes: 1500,
                net_histogram: Some(delta_hist),
                ..Default::default()
            },
            is_incremental_safe: true,
            ..Default::default()
        };
        let crc = delta.into_complete_crc(0).unwrap();
        let stats = crc.file_stats().unwrap();
        let hist = stats.file_size_histogram().unwrap();
        assert_eq!(hist.file_counts[0], 2);
        assert_eq!(hist.total_bytes[0], 1500);
    }

    #[test]
    fn into_complete_crc_without_histogram() {
        // add_files_delta() produces a CrcDelta with no histogram delta, so
        // into_complete_crc cannot construct a file size histogram.
        let delta = CrcDelta {
            protocol: Some(test_protocol()),
            metadata: Some(Metadata::default()),
            ..add_files_delta(0, 0)
        };
        let crc = delta.into_complete_crc(0).unwrap();
        let stats = crc.file_stats().unwrap();
        assert!(stats.file_size_histogram().is_none());
    }

    #[test]
    fn apply_merges_histogram_with_non_default_boundaries() {
        // Base CRC with custom 3-bin histogram: [0, 200) [200, 1000) [1000, inf)
        let boundaries = vec![0, 200, 1000];
        let base_hist = FileSizeHistogram::try_new(
            boundaries.clone(),
            vec![2, 1, 0], // 2 files in bin 0, 1 in bin 1
            vec![300, 500, 0],
        )
        .unwrap();
        let base = Crc {
            file_stats_state: FileStatsState::Complete(FileStats {
                num_files: 3,
                table_size_bytes: 800,
                file_size_histogram: Some(base_hist),
            }),
            ..Default::default()
        };

        // Delta with matching non-default boundaries: +100 and +1500, -150
        let mut delta_hist = FileSizeHistogram::create_empty_with_boundaries(boundaries).unwrap();
        delta_hist.insert(100).unwrap(); // bin 0
        delta_hist.insert(1500).unwrap(); // bin 2
        delta_hist.remove(150).unwrap(); // bin 0

        let delta = CrcDelta {
            file_stats: FileStatsDelta {
                gross_add_files: 2,
                gross_remove_files: 1,
                gross_add_bytes: 1600,
                gross_remove_bytes: 150,
                net_histogram: Some(delta_hist),
                ..Default::default()
            },
            is_incremental_safe: true,
            ..Default::default()
        };

        let crc = base.apply(delta, 1);

        // Histogram should be preserved (boundaries match)
        let stats = crc.file_stats().unwrap();
        let hist = stats.file_size_histogram().unwrap();
        assert_eq!(hist.sorted_bin_boundaries, vec![0, 200, 1000]);
        assert_eq!(hist.file_counts, vec![2, 1, 1]); // (2+1-1), (1+0-0), (0+1-0)
        assert_eq!(hist.total_bytes, vec![250, 500, 1500]); // (300+100-150), (500+0-0), (0+1500-0)
        assert_eq!(stats.num_files(), 4);
        assert_eq!(stats.table_size_bytes(), 2250);
    }
}
