//! Typed state enums for CRC tracking.
//!
//! Each enum encodes both *what we know* about a slice of CRC state and *the trustworthiness*
//! of those values. Variants carry data exactly when it makes sense for that state, making
//! invalid reads unrepresentable: the compiler prevents reading an absolute count from a
//! degraded state because the field does not exist there.
//!
//! - [`FileStatsState`] tracks file-stat validity (Complete / Indeterminate, and under
//!   adaptiveMetadata, PendingManifestTrees).
//! - [`DomainMetadataState`] tracks domain-metadata completeness (Complete / Partial).
//! - [`SetTransactionState`] tracks set-transaction completeness (Complete / Partial).

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use delta_kernel_derive::internal_api;

use super::file_stats::FileStats;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::Version;
use crate::actions::{DomainMetadata, SetTransaction};
use crate::{KernelError, KernelResult};

/// The state of file statistics for a CRC.
///
/// # State transitions during `Crc::apply`
///
/// | Current       | + safe op     | + unsafe op or missing counted size |
/// |---------------|---------------|------------------------------------|
/// | Complete      | Complete      | Indeterminate                      |
/// | Indeterminate | Indeterminate | Indeterminate                      |
///
/// Under adaptiveMetadata, a manifest commit records its file changes only in its manifest tree,
/// so applying one turns `Complete` into `PendingManifestTrees`. Pending stats stay pending across
/// later manifest commits and commits without add or remove actions. Add or remove actions in the
/// same delta as a manifest commit, or after one, make the stats `Indeterminate`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileStatsState {
    /// File stats are known-correct absolute totals. The carried [`FileStats`]'s
    /// `file_size_histogram` is optional: `Some` when the CRC source had a histogram (or full
    /// replay produced one), `None` when the source lacked one. Safe to write to disk (with or
    /// without histogram).
    Complete(FileStats),
    /// File stats cannot be determined incrementally. Reasons include a non-incremental
    /// operation (like `ANALYZE STATS`) that re-adds files without corresponding removes,
    /// or a counted remove action with a missing `size` field. A full add/remove reconciliation
    /// pass can recover `Complete`.
    Indeterminate {
        /// Operation that prevented incremental statistics, when known.
        unsupported_operation: Option<String>,
    },
    /// File stats are `base` plus the file changes of adaptiveMetadata manifest commits, which
    /// record them only in their manifest trees. No commit after `base` logs add or remove
    /// actions, so reading the trees completes the stats (see
    /// [`Snapshot::write_checksum`](crate::snapshot::Snapshot::write_checksum)).
    #[cfg(feature = "adaptive-metadata-in-dev")]
    PendingManifestTrees {
        /// The file stats before the manifest commits.
        base: FileStats,
        /// The versions of the manifest commits, oldest first. Each commit's content root is at
        /// its own version.
        manifest_commits: Vec<Version>,
    },
}

impl FileStatsState {
    /// Returns absolute file stats only when `Complete`. Returns `None` for `Indeterminate`.
    pub fn file_stats(&self) -> Option<&FileStats> {
        match self {
            Self::Complete(stats) => Some(stats),
            _ => None,
        }
    }

    /// Returns `true` if file stats are known-correct absolute totals. Also gates whether
    /// the CRC is safe to write to disk: only `Complete` CRCs have well-defined on-disk
    /// representations.
    pub fn is_complete(&self) -> bool {
        matches!(self, Self::Complete(_))
    }

    /// Returns `true` if file stats cannot be determined incrementally and require a full
    /// add/remove reconciliation pass to recover.
    // Downstream tests need `internal-api` to access the CRC module.
    #[cfg(any(test, all(feature = "test-utils", feature = "internal-api")))]
    pub fn is_indeterminate(&self) -> bool {
        matches!(self, Self::Indeterminate { .. })
    }
}

// TODO(#2568): make `Default` test-only. `Crc::default()` produces a Complete-zero CRC
//              that passes `is_complete()` and could be silently written.
impl Default for FileStatsState {
    fn default() -> Self {
        Self::Complete(FileStats::default())
    }
}

// ============================================================================
// Domain metadata state
// ============================================================================

/// The completeness state of cached domain metadata in a CRC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainMetadataState {
    /// The CRC file had the `domainMetadata` field (possibly as an empty array). The map
    /// is the full set of active (non-removed) domains at this version; a domain not in the
    /// map does not exist.
    Complete(HashMap<String, DomainMetadata>),

    /// The CRC file did not have the `domainMetadata` field, so the full active-domain set is
    /// unknown. Hits in the map are authoritative (definitely present at this version); misses
    /// are NOT (the domain may exist in a commit the CRC did not account for), so a miss requires
    /// a further log scan. The map is empty for a stale CRC that was not incrementally replayed,
    /// and populated when incremental CRC replay folds in the commits after it.
    Partial(HashMap<String, DomainMetadata>),
}

impl Default for DomainMetadataState {
    fn default() -> Self {
        Self::Partial(HashMap::new())
    }
}

impl DomainMetadataState {
    /// Builds complete state, rejecting tombstones and duplicate domains.
    #[internal_api]
    pub(crate) fn try_complete(
        values: impl IntoIterator<Item = DomainMetadata>,
    ) -> KernelResult<Self> {
        Ok(Self::Complete(domain_metadata_map(values, true)?))
    }

    /// Builds partial state, rejecting duplicate domains.
    #[internal_api]
    pub(crate) fn try_partial(
        values: impl IntoIterator<Item = DomainMetadata>,
    ) -> KernelResult<Self> {
        Ok(Self::Partial(domain_metadata_map(values, false)?))
    }
}

fn domain_metadata_map(
    values: impl IntoIterator<Item = DomainMetadata>,
    reject_tombstones: bool,
) -> KernelResult<HashMap<String, DomainMetadata>> {
    let values = values.into_iter();
    let mut result = HashMap::with_capacity(values.size_hint().0);
    for value in values {
        let domain = value.domain().to_string();
        if reject_tombstones && value.is_removed() {
            return Err(KernelError::generic(format!(
                "complete CRC state contains domain-metadata tombstone for {domain}"
            )));
        }
        match result.entry(domain) {
            Entry::Vacant(entry) => {
                entry.insert(value);
            }
            Entry::Occupied(entry) => {
                return Err(KernelError::generic(format!(
                    "CRC state contains duplicate domain {}",
                    entry.key()
                )));
            }
        }
    }
    Ok(result)
}

#[cfg(any(test, all(feature = "test-utils", feature = "internal-api")))]
#[allow(clippy::panic)]
impl DomainMetadataState {
    /// Test-only: returns the map if `Complete`, panics otherwise.
    pub fn expect_complete(&self) -> &HashMap<String, DomainMetadata> {
        match self {
            Self::Complete(map) => map,
            other => panic!("expected Complete, got {other:?}"),
        }
    }

    /// Test-only: returns the map if `Partial`, panics otherwise.
    pub fn expect_partial(&self) -> &HashMap<String, DomainMetadata> {
        match self {
            Self::Partial(map) => map,
            other => panic!("expected Partial, got {other:?}"),
        }
    }
}

// ============================================================================
// Set transaction state
// ============================================================================

/// The completeness state of cached set transactions in a CRC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetTransactionState {
    /// The CRC file had the `setTransactions` field (possibly as an empty array). The map is
    /// the full set of active transactions at this version; an `app_id` not in the map has no
    /// active transaction.
    Complete(HashMap<String, SetTransaction>),

    /// The CRC file did not have the `setTransactions` field. The map starts empty and gets
    /// populated by incremental CRC replay over the JSON commits after the latest stale CRC.
    /// Hits are authoritative (definitely present at this version); misses are NOT
    /// (the app_id may have a transaction in older commits), so callers must do a further log
    /// scan.
    Partial(HashMap<String, SetTransaction>),
}

impl Default for SetTransactionState {
    fn default() -> Self {
        Self::Partial(HashMap::new())
    }
}

impl SetTransactionState {
    /// Builds complete state, rejecting duplicate application IDs.
    #[internal_api]
    pub(crate) fn try_complete(
        values: impl IntoIterator<Item = SetTransaction>,
    ) -> KernelResult<Self> {
        Ok(Self::Complete(transaction_map(values)?))
    }

    /// Builds partial state, rejecting duplicate application IDs.
    #[internal_api]
    pub(crate) fn try_partial(
        values: impl IntoIterator<Item = SetTransaction>,
    ) -> KernelResult<Self> {
        Ok(Self::Partial(transaction_map(values)?))
    }
}

fn transaction_map(
    values: impl IntoIterator<Item = SetTransaction>,
) -> KernelResult<HashMap<String, SetTransaction>> {
    let values = values.into_iter();
    let mut result = HashMap::with_capacity(values.size_hint().0);
    for value in values {
        let app_id = value.app_id.clone();
        match result.entry(app_id) {
            Entry::Vacant(entry) => {
                entry.insert(value);
            }
            Entry::Occupied(entry) => {
                return Err(KernelError::generic(format!(
                    "CRC state contains duplicate transaction application id {}",
                    entry.key()
                )));
            }
        }
    }
    Ok(result)
}

#[cfg(any(test, all(feature = "test-utils", feature = "internal-api")))]
#[allow(clippy::panic)]
impl SetTransactionState {
    /// Test-only: returns the map if `Complete`, panics otherwise.
    pub fn expect_complete(&self) -> &HashMap<String, SetTransaction> {
        match self {
            Self::Complete(map) => map,
            other => panic!("expected Complete, got {other:?}"),
        }
    }

    /// Test-only: returns the map if `Partial`, panics otherwise.
    pub fn expect_partial(&self) -> &HashMap<String, SetTransaction> {
        match self {
            Self::Partial(map) => map,
            other => panic!("expected Partial, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crc::FileSizeHistogram;

    #[test]
    fn complete_with_histogram_returns_file_stats_with_histogram() {
        let state = FileStatsState::Complete(FileStats {
            num_files: 10,
            table_size_bytes: 5000,
            file_size_histogram: Some(FileSizeHistogram::create_default()),
        });
        let stats = state.file_stats().unwrap();
        assert_eq!(stats.num_files(), 10);
        assert_eq!(stats.table_size_bytes(), 5000);
        assert!(stats.file_size_histogram().is_some());
    }

    #[test]
    fn complete_without_histogram_returns_file_stats_without_histogram() {
        let state = FileStatsState::Complete(FileStats {
            num_files: 10,
            table_size_bytes: 5000,
            file_size_histogram: None,
        });
        let stats = state.file_stats().unwrap();
        assert_eq!(stats.num_files(), 10);
        assert_eq!(stats.table_size_bytes(), 5000);
        assert!(stats.file_size_histogram().is_none());
    }

    #[test]
    fn indeterminate_returns_none_for_file_stats() {
        assert!(
            FileStatsState::Indeterminate {
                unsupported_operation: None,
            }
            .file_stats()
            .is_none()
        );
    }

    #[test]
    fn is_predicates_match_variants() {
        let complete = FileStatsState::default();
        assert!(complete.is_complete());
        assert!(!complete.is_indeterminate());

        let indet = FileStatsState::Indeterminate {
            unsupported_operation: None,
        };
        assert!(!indet.is_complete());
        assert!(indet.is_indeterminate());
    }

    #[test]
    fn default_is_complete_zero() {
        assert_eq!(
            FileStatsState::default(),
            FileStatsState::Complete(FileStats {
                num_files: 0,
                table_size_bytes: 0,
                file_size_histogram: None,
            })
        );
    }

    // ===== DomainMetadataState =====

    #[test]
    fn dm_state_default_is_empty_partial() {
        assert_eq!(
            DomainMetadataState::default(),
            DomainMetadataState::Partial(HashMap::new())
        );
    }

    #[test]
    fn partial_domain_metadata_preserves_tombstones_and_rejects_duplicates() {
        let tombstone = DomainMetadata::remove("domain".to_string(), "{}".to_string());
        let state = DomainMetadataState::try_partial([tombstone]).unwrap();
        assert!(state.expect_partial()["domain"].is_removed());

        let domains = [
            DomainMetadata::new("domain".to_string(), "{}".to_string()),
            DomainMetadata::new("domain".to_string(), "{}".to_string()),
        ];
        assert!(DomainMetadataState::try_partial(domains).is_err());
    }

    // ===== SetTransactionState =====

    #[test]
    fn set_txn_state_default_is_empty_partial() {
        assert_eq!(
            SetTransactionState::default(),
            SetTransactionState::Partial(HashMap::new())
        );
    }

    #[test]
    fn partial_set_transactions_reject_duplicates() {
        let transactions = [
            SetTransaction::new("app".to_string(), 1, None),
            SetTransaction::new("app".to_string(), 2, None),
        ];
        assert!(SetTransactionState::try_partial(transactions).is_err());
    }
}
