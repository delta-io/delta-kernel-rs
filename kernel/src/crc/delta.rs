//! Incremental CRC state updates via commit deltas.
//!
//! A [`CrcDelta`] aggregates the CRC-relevant changes from commits `(X, Y]`. Applying it to a
//! base CRC at `X` yields the CRC at `Y`: `Crc[X] + CrcDelta = Crc[Y]`. [`Crc::apply`] is the
//! consumer.

use std::collections::HashMap;

#[cfg(feature = "adaptive-metadata-in-dev")]
use tracing::debug;
use tracing::warn;

use super::file_stats::FileStatsDelta;
use super::{
    Crc, DomainMetadataState, FileSizeHistogram, FileStats, FileStatsState, SetTransactionState,
};
use crate::Version;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::LastManifestCommit;
use crate::actions::{DomainMetadata, Metadata, Protocol, SetTransaction};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::table_features::TableFeature;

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
    /// In-commit timestamp at `Y`. Replaces the base's ICT unconditionally
    /// (whether `Some` or `None`).
    pub(crate) in_commit_timestamp: Option<i64>,
    /// `lastManifestCommit` at `Y`. Replaces the base's value unconditionally (whether `Some` or
    /// `None`), since every adaptiveMetadata commit carries the value forward.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) last_manifest_commit: Option<LastManifestCommit>,
    /// Newest `lastManifestCommit` named by any commit in `(X, Y]`. It can be set when
    /// `last_manifest_commit` is `None`, because commits need not carry the pointer once
    /// adaptiveMetadata is removed.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) newest_manifest_commit: Option<LastManifestCommit>,
    /// Whether a protocol action in `(X, Y]` that `protocol` supersedes has adaptiveMetadata.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) older_protocol_has_adaptive_metadata: bool,
    /// Whether a protocol action in `(X, Y]` that `protocol` supersedes lacks adaptiveMetadata.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) older_protocol_lacks_adaptive_metadata: bool,
    /// Whether the file-stats portion of this delta can be applied incrementally. When `false`,
    /// [`Crc::apply`] transitions [`FileStatsState`] to `Indeterminate`. Producers set this to
    /// `false` when file-stat changes cannot be tracked safely or their policy excludes
    /// incremental construction. Replay rejects unknown operations only when their commit
    /// contains file actions; transactions exclude custom operations even without file
    /// actions. A manifest commit after the base also makes file stats `Indeterminate`; that
    /// depends on the base, so the consumers decide it (see `is_incremental_safe_over`).
    pub(crate) is_incremental_safe: bool,
    /// Unsupported operation, when known, if `is_incremental_safe` is false.
    pub(crate) unsupported_operation: Option<String>,
}

impl CrcDelta {
    /// Convert this delta into a fresh [`Crc`] at `version`. Used when the delta represents the
    /// entire table state: CREATE TABLE (version 0), or a full-history reverse replay over all
    /// commits when no CRC or checkpoint is available.
    ///
    /// Because the delta covers the whole table, the resulting domain-metadata and
    /// set-transaction states are [`Complete`](DomainMetadataState::Complete) (authoritative).
    /// If the file-stats portion is not incremental-safe, or the delta includes an adaptiveMetadata
    /// manifest commit, file stats are [`Indeterminate`](FileStatsState::Indeterminate).
    ///
    /// Returns `None` if protocol or metadata are missing (both are required for a valid CRC).
    pub(crate) fn into_complete_crc(self, version: Version) -> Option<Crc> {
        let is_incremental_safe = self.is_incremental_safe_over(None);
        let protocol = self.protocol?;
        let metadata = self.metadata?;
        // Drop tombstones (a from-scratch state has no prior domains to remove).
        let domain_metadata_state = DomainMetadataState::Complete(
            self.domain_metadata
                .into_iter()
                .filter(|(_, dm)| !dm.is_removed())
                .collect(),
        );
        let set_transaction_state = SetTransactionState::Complete(self.set_transactions);
        let file_stats_state = if is_incremental_safe {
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
            #[cfg(feature = "adaptive-metadata-in-dev")]
            last_manifest_commit_opt: self.last_manifest_commit,
            ..Default::default()
        })
    }

    /// The newest manifest commit this delta names, if `base_protocol`, this delta's `protocol`, or
    /// a protocol it supersedes has adaptiveMetadata. Otherwise a pointer is ignored.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) fn manifest_commit(
        &self,
        base_protocol: Option<&Protocol>,
    ) -> Option<&LastManifestCommit> {
        let has_adaptive_metadata = |protocol: &Protocol| {
            protocol.has_table_feature(&TableFeature::AdaptiveMetadataPreview)
        };
        let had_adaptive_metadata = self.older_protocol_has_adaptive_metadata
            || self
                .protocol
                .iter()
                .chain(base_protocol)
                .any(has_adaptive_metadata);
        self.newest_manifest_commit
            .as_ref()
            .filter(|_| had_adaptive_metadata)
    }

    /// Whether a protocol in this delta, `protocol` or one it supersedes, lacks adaptiveMetadata.
    /// On top of a base with the feature, this means a commit in the delta removed it.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) fn has_protocol_without_adaptive_metadata(&self) -> bool {
        self.older_protocol_lacks_adaptive_metadata
            || self.protocol.as_ref().is_some_and(|protocol| {
                !protocol.has_table_feature(&TableFeature::AdaptiveMetadataPreview)
            })
    }

    /// Whether this delta's file stats can be counted on top of `base` (its version and
    /// protocol), or on their own when `base` is `None`.
    ///
    /// A manifest commit after the base may keep its file changes only in its manifest tree, so
    /// the delta's add and remove actions do not count them. With no base, any manifest commit
    /// counts. See [`Self::manifest_commit`] for when a pointer is ignored.
    fn is_incremental_safe_over(&self, base: Option<(Version, &Protocol)>) -> bool {
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(pointer) = self
            .manifest_commit(base.map(|(_, protocol)| protocol))
            .filter(|pointer| {
                base.is_none_or(|(version, _)| {
                    pointer.may_have_tree_only_file_actions_after(version)
                })
            })
        {
            debug!(
                manifest_commit = pointer.version,
                base_version = ?base.map(|(version, _)| version),
                "file stats are unknown after an adaptiveMetadata manifest commit"
            );
            return false;
        }
        #[cfg(not(feature = "adaptive-metadata-in-dev"))]
        let _ = base;
        self.is_incremental_safe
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
    ///   preserved in both cases.
    /// - File stats: governed by the [`FileStatsState`] state machine. If the base or the delta has
    ///   adaptiveMetadata, a manifest commit after `self.version` makes them `Indeterminate`.
    pub(crate) fn apply(mut self, delta: CrcDelta, new_version: Version) -> Self {
        debug_assert!(
            new_version > self.version,
            "Crc::apply must advance version: self.version={}, new_version={}",
            self.version,
            new_version
        );
        let is_incremental_safe =
            delta.is_incremental_safe_over(Some((self.version, &self.protocol)));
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
        let map = match &mut self.domain_metadata_state {
            DomainMetadataState::Complete(m) | DomainMetadataState::Partial(m) => m,
        };
        merge_domain_metadata(map, delta.domain_metadata);

        // Apply the delta onto the CRC's existing map: upsert each entry (newest wins).
        // The variant (Complete or Partial) stays the same since a delta never changes whether
        // the base was authoritative.
        let map = match &mut self.set_transaction_state {
            SetTransactionState::Complete(m) | SetTransactionState::Partial(m) => m,
        };
        map.extend(delta.set_transactions);

        // In-commit timestamp at `Y` (end of the range). Unconditional replace; `None` is a
        // legal value (ICT disabled at `Y`).
        self.in_commit_timestamp_opt = delta.in_commit_timestamp;
        #[cfg(feature = "adaptive-metadata-in-dev")]
        {
            self.last_manifest_commit_opt = delta.last_manifest_commit;
        }

        self.file_stats_state = transition_file_stats(
            &self.file_stats_state,
            &delta.file_stats,
            is_incremental_safe,
            delta.unsupported_operation,
        );

        // These fields describe one exact table version and are not maintained by incremental
        // replay. Keeping them would make the advanced CRC expose stale state.
        self.txn_id = None;
        self.all_files = None;
        self.num_deleted_records_opt = None;
        self.num_deletion_vectors_opt = None;
        self.deleted_record_counts_histogram_opt = None;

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

/// Compute the next [`FileStatsState`] given the current state and an incoming delta.
///
/// See [`FileStatsState`] for the full transition table.
fn transition_file_stats(
    current: &FileStatsState,
    delta: &FileStatsDelta,
    is_incremental_safe: bool,
    unsupported_operation: Option<String>,
) -> FileStatsState {
    match current {
        // Indeterminate is terminal in incremental replay. A future full add/remove dedup
        // pass could recover Complete.
        FileStatsState::Indeterminate { .. } => current.clone(),
        // A non-incremental delta makes incremental tracking impossible; a full
        // reconciliation can recover.
        _ if !is_incremental_safe => FileStatsState::Indeterminate {
            unsupported_operation,
        },
        FileStatsState::Complete(stats) => {
            // Counts and bytes have no non-negative check.
            let (Some(num_files), Some(table_size_bytes)) = (
                stats.num_files.checked_add(delta.net_files()),
                stats.table_size_bytes.checked_add(delta.net_bytes()),
            ) else {
                warn!("File count or size overflows, file stats are indeterminate");
                return FileStatsState::Indeterminate {
                    unsupported_operation: None,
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
    #[cfg(feature = "adaptive-metadata-in-dev")]
    use crate::unit_test_utils::adaptive_metadata_fixtures::adaptive_metadata_protocol_and_metadata;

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
            num_deleted_records_opt: Some(0),
            num_deletion_vectors_opt: Some(0),
            deleted_record_counts_histogram_opt: Some(
                DeletedRecordCountsHistogram::try_new(vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0]).unwrap(),
            ),
            ..base_crc()
        }
        .apply(CrcDelta::default(), 1);

        assert_eq!(crc.txn_id, None);
        assert_eq!(crc.all_files, None);
        assert_eq!(crc.num_deleted_records_opt, None);
        assert_eq!(crc.num_deletion_vectors_opt, None);
        assert_eq!(crc.deleted_record_counts_histogram_opt, None);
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
                unsupported_operation: None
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
        let delta = CrcDelta {
            last_manifest_commit: manifest_pointer(delta),
            ..add_files_delta(0, 0)
        };
        let crc = Crc {
            last_manifest_commit_opt: manifest_pointer(base),
            ..base_crc()
        }
        .apply(delta.clone(), 1);
        assert_eq!(crc.last_manifest_commit_opt, delta.last_manifest_commit);
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn amt_protocol() -> Protocol {
        adaptive_metadata_protocol_and_metadata().0
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn manifest_pointer(pointer: Option<(i64, i64)>) -> Option<LastManifestCommit> {
        pointer
            .map(|(version, content_root)| LastManifestCommit::new(version, content_root).unwrap())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn assert_num_files(crc: &Crc, expected_num_files: Option<i64>) {
        match expected_num_files {
            Some(num_files) => assert_eq!(crc.file_stats().map(|s| s.num_files()), Some(num_files)),
            None => assert_eq!(
                crc.file_stats_state,
                FileStatsState::Indeterminate {
                    unsupported_operation: None
                }
            ),
        }
    }

    // The base CRC is at version 2 with 10 files and the delta adds 3. `older_amt` marks an older
    // protocol in the delta with adaptiveMetadata. `None` expects Indeterminate file stats.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest]
    #[case::manifest_commit_after_base(amt_protocol(), None, false, Some((3, 3)), None)]
    #[case::lagging_content_root_after_base(amt_protocol(), None, false, Some((3, 1)), None)]
    #[case::manifest_commit_at_base(amt_protocol(), None, false, Some((2, 2)), Some(13))]
    #[case::no_manifest_commit(amt_protocol(), None, false, None, Some(13))]
    #[case::without_adaptive_metadata(test_protocol(), None, false, Some((3, 3)), Some(13))]
    #[case::adaptive_metadata_enabled_by_delta(
        test_protocol(),
        Some(amt_protocol()),
        false,
        Some((3, 3)),
        None
    )]
    #[case::adaptive_metadata_removed_by_delta(
        amt_protocol(),
        Some(test_protocol()),
        false,
        Some((3, 3)),
        None
    )]
    #[case::adaptive_metadata_enabled_and_removed_by_delta(
        test_protocol(),
        Some(test_protocol()),
        true,
        Some((3, 3)),
        None
    )]
    fn test_apply_file_stats_after_manifest_commit(
        #[case] base_protocol: Protocol,
        #[case] delta_protocol: Option<Protocol>,
        #[case] older_amt: bool,
        #[case] pointer: Option<(i64, i64)>,
        #[case] expected_num_files: Option<i64>,
    ) {
        let base = Crc {
            version: 2,
            protocol: base_protocol,
            ..base_crc()
        };
        let delta = CrcDelta {
            protocol: delta_protocol,
            older_protocol_has_adaptive_metadata: older_amt,
            newest_manifest_commit: manifest_pointer(pointer),
            ..add_files_delta(3, 300)
        };
        assert_num_files(&base.apply(delta, 4), expected_num_files);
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

    // With no base, any manifest commit counts. `None` expects Indeterminate file stats.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest]
    #[case::manifest_commit(amt_protocol(), false, Some((0, 0)), None)]
    #[case::no_manifest_commit(amt_protocol(), false, None, Some(5))]
    #[case::without_adaptive_metadata(test_protocol(), false, Some((0, 0)), Some(5))]
    #[case::adaptive_metadata_removed(test_protocol(), true, Some((0, 0)), None)]
    fn test_into_complete_crc_file_stats_after_manifest_commit(
        #[case] protocol: Protocol,
        #[case] older_amt: bool,
        #[case] pointer: Option<(i64, i64)>,
        #[case] expected_num_files: Option<i64>,
    ) {
        let delta = CrcDelta {
            protocol: Some(protocol),
            metadata: Some(Metadata::default()),
            older_protocol_has_adaptive_metadata: older_amt,
            newest_manifest_commit: manifest_pointer(pointer),
            ..add_files_delta(5, 1000)
        };
        assert_num_files(&delta.into_complete_crc(1).unwrap(), expected_num_files);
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
