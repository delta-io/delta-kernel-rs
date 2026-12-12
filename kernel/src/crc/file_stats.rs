//! File statistics and deltas for CRC tracking.
//!
//! [`FileStats`] represents absolute file-level statistics (count, size, histogram) for a table
//! version. [`FileStatsDelta`] captures the net changes from a single commit as a single delta
//! [`FileSizeHistogram`] (adds minus removes).
//!
//! [`FileStatsDelta`] captures how many files were added/removed and their total sizes. It can be
//! produced from either:
//! 1. In-memory transaction data via [`FileStatsDelta::try_compute_for_txn`]
//! 2. A parsed .json commit file

use std::borrow::Borrow;
use std::sync::LazyLock;

use delta_kernel_derive::internal_api;
use tracing::warn;

use super::FileSizeHistogram;
use crate::engine_data::{FilteredEngineData, GetData, TypedGetData as _};
use crate::expressions::column_name;
use crate::schema::{ColumnName, ColumnNamesAndTypes, DataType};
use crate::utils::require;
use crate::{EngineData, KernelError, KernelResult, RowVisitor};

/// File-level statistics for a table version: total file count, size, and histogram.
///
/// Obtained via [`Snapshot::get_file_stats_if_present`] or [`Crc::file_stats()`]. Returns
/// `None` when the source CRC's `file_stats_state` is not `Complete`.
///
/// [`Snapshot::get_file_stats_if_present`]: crate::snapshot::Snapshot::get_file_stats_if_present
/// [`Crc::file_stats()`]: super::Crc::file_stats
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileStats {
    /// Number of active [`Add`](crate::actions::Add) file actions in this table version.
    pub(crate) num_files: i64,
    /// Total size of the table in bytes (sum of all active
    /// [`Add`](crate::actions::Add) file sizes).
    pub(crate) table_size_bytes: i64,
    /// Size distribution of active files, if available.
    pub(crate) file_size_histogram: Option<FileSizeHistogram>,
}

impl FileStats {
    /// Creates complete file statistics after validating the aggregate values.
    ///
    /// # Errors
    ///
    /// Returns an error for negative file or byte totals, or negative histogram bins.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn try_new(
        num_files: i64,
        table_size_bytes: i64,
        file_size_histogram: Option<FileSizeHistogram>,
    ) -> KernelResult<Self> {
        for (name, value) in [
            ("numFiles", num_files),
            ("tableSizeBytes", table_size_bytes),
        ] {
            if value < 0 {
                return Err(KernelError::generic(format!(
                    "CRC has invalid {name}: expected a non-negative value, got {value}"
                )));
            }
        }
        let file_size_histogram = file_size_histogram
            .map(FileSizeHistogram::check_non_negative)
            .transpose()
            .map_err(|error| KernelError::generic(error.to_string()))?;
        Ok(Self {
            num_files,
            table_size_bytes,
            file_size_histogram,
        })
    }

    /// Returns the number of active [`Add`](crate::actions::Add) file actions in this table
    /// version.
    pub fn num_files(&self) -> i64 {
        self.num_files
    }

    /// Returns the total size of the table in bytes (sum of all active
    /// [`Add`](crate::actions::Add) file sizes).
    pub fn table_size_bytes(&self) -> i64 {
        self.table_size_bytes
    }

    /// Returns the size distribution of active files, if available.
    pub fn file_size_histogram(&self) -> Option<&FileSizeHistogram> {
        self.file_size_histogram.as_ref()
    }
}

/// Gross file-change totals from a single commit, plus an optional net file-size histogram.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct FileStatsDelta {
    pub(crate) gross_add_files: u64,
    pub(crate) gross_remove_files: u64,
    pub(crate) gross_add_bytes: u64,
    pub(crate) gross_remove_bytes: u64,
    /// Net change in file size histogram (adds minus removes per bin). May contain negative
    /// values in bins where more files were removed than added. `None` when the delta source
    /// does not provide histogram data.
    pub(crate) net_histogram: Option<FileSizeHistogram>,
}

/// How a commit's file actions contribute to incremental statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileStatsPolicy {
    ApplyAll,
    IgnoreAdds,
    IgnoreRemoves,
    Unsupported,
}

impl FileStatsPolicy {
    /// Selects which file actions contribute to incremental checksum statistics.
    /// Operation names are matched exactly, including case.
    pub(crate) fn for_operation(operation: &str) -> Self {
        // These operation-name heuristics depend on writer conventions. The protocol proposal at
        // https://github.com/delta-io/delta/pull/6798 makes the add/remove policy explicit through
        // `commitInfo.incremental`.
        match operation {
            // These operations update metadata on existing files by re-adding them.
            "COMPUTE STATS"
            | "ROW TRACKING BACKFILL"
            | "ROW TRACKING UNBACKFILL"
            | "DROP FEATURE"
            | "LIQUID BACKFILL"
            | "LIQUID TAGGING"
            | "REPLACE PARTITIONED BY WITH CLUSTER BY" => Self::IgnoreAdds,
            // These tombstones protect deletion vectors from VACUUM without removing data files.
            "Deletion Vector Tombstones" => Self::IgnoreRemoves,
            // Data writes.
            "WRITE"
            | "STREAMING UPDATE"
            | "DELETE"
            | "UPDATE"
            | "MERGE"
            | "TRUNCATE"
            // Table creation and replacement.
            | "CREATE TABLE"
            | "CREATE TABLE AS SELECT"
            | "REPLACE TABLE"
            | "REPLACE TABLE AS SELECT"
            | "CREATE OR REPLACE TABLE AS SELECT"
            // Schema and table metadata changes.
            | "ADD COLUMNS"
            | "DROP COLUMNS"
            | "RENAME COLUMN"
            | "CHANGE COLUMN"
            | "CHANGE COLUMNS"
            | "REPLACE COLUMNS"
            | "UPDATE SCHEMA"
            | "REMOVE COLUMN MAPPING"
            | "ADD CONSTRAINT"
            | "DROP CONSTRAINT"
            | "UPGRADE PROTOCOL"
            // Maintenance operations.
            | "OPTIMIZE"
            | "RECOMPRESSION"
            | "REORG"
            | "VACUUM START"
            | "VACUUM END"
            | "REPAIR METADATA"
            | "CLUSTER BY"
            | "Empty Commit"
            | "DOMAIN METADATA CLEANUP" => Self::ApplyAll,
            // Manual updates and unrecognized operations have no trusted file-action policy.
            _ => Self::Unsupported,
        }
    }
}

/// Returns `true` if the given operation can be safely tracked by incremental file stats.
///
/// Replay accepts known operation names and applies their add/remove exclusions before counting
/// file actions. Unknown operations return `false`.
pub(crate) fn is_incremental_safe_operation(operation: &str) -> bool {
    FileStatsPolicy::for_operation(operation) != FileStatsPolicy::Unsupported
}

impl FileStatsDelta {
    /// Adds another delta's gross totals and net histogram, using matching bin boundaries.
    /// If either delta has no histogram, or the histograms overflow when combined, the combined
    /// delta has none.
    pub(crate) fn accumulate(&mut self, source: &Self) {
        self.gross_add_files += source.gross_add_files;
        self.gross_remove_files += source.gross_remove_files;
        self.gross_add_bytes += source.gross_add_bytes;
        self.gross_remove_bytes += source.gross_remove_bytes;
        if let (Some(target), Some(source)) = (&mut self.net_histogram, &source.net_histogram) {
            if let Err(e) = target.try_accumulate(source) {
                warn!("Dropping file size histogram: {e}");
                self.net_histogram = None;
            }
        } else {
            self.net_histogram = None;
        }
    }

    /// Clears counters and histogram bins while retaining boundaries and allocations.
    pub(crate) fn clear(&mut self) {
        if let Some(histogram) = self.net_histogram.as_mut() {
            histogram.file_counts.fill(0);
            histogram.total_bytes.fill(0);
        }
        *self = Self {
            net_histogram: self.net_histogram.take(),
            ..Default::default()
        };
    }

    /// Net change in file count (added minus removed), or `None` if it does not fit in an `i64`.
    pub(crate) fn net_files(&self) -> Option<i64> {
        checked_net(self.gross_add_files, self.gross_remove_files)
    }

    /// Net change in total bytes (added minus removed), or `None` if it does not fit in an `i64`.
    pub(crate) fn net_bytes(&self) -> Option<i64> {
        checked_net(self.gross_add_bytes, self.gross_remove_bytes)
    }

    /// Compute file stats and a delta histogram from a transaction's staged add and remove
    /// metadata.
    ///
    /// A commit writes three kinds of file actions:
    ///   (1) Add actions (from `add_files_metadata`)
    ///   (2) Remove actions (from `remove_files_metadata`)
    ///   (3) DV update actions (which contain both a Remove and an Add for the same file at
    ///       the same size).
    ///
    /// Only the first two need visiting -- DV updates have a net-zero effect on file counts,
    /// sizes, and histograms.
    ///
    /// `bin_boundaries` specifies the histogram bin boundaries to use. When `Some`, the
    /// delta histogram is built with those boundaries (matching the previous CRC's histogram).
    /// When `None`, the standard default boundaries are used. Callers should pass the previous
    /// CRC's boundaries when available so that `try_apply_delta` in [`Crc::apply`] succeeds.
    pub(crate) fn try_compute_for_txn(
        add_files_metadata: &[impl AsRef<dyn EngineData>],
        remove_files_metadata: &[impl Borrow<FilteredEngineData>],
        bin_boundaries: Option<&[i64]>,
    ) -> KernelResult<Self> {
        let mut histogram = Some(match bin_boundaries {
            Some(b) => FileSizeHistogram::create_empty_with_boundaries(b.to_vec())?,
            None => FileSizeHistogram::create_default(),
        });
        let mut gross_add_files = 0u64;
        let mut gross_remove_files = 0u64;
        let mut gross_add_bytes = 0u64;
        let mut gross_remove_bytes = 0u64;

        // Visit add files (insert into histogram). Every row is a file being added.
        for batch in add_files_metadata {
            let mut visitor = FileStatsVisitor::new(None, false, &mut histogram);
            visitor.visit_rows_of(batch.as_ref())?;
            gross_add_files += visitor.count;
            gross_add_bytes += visitor.total_size;
        }

        // Visit remove files (remove from histogram). Each FilteredEngineData has its own
        // selection vector, so we create a visitor per batch.
        for filtered_batch in remove_files_metadata {
            let filtered_batch = filtered_batch.borrow();
            let sv = filtered_batch.selection_vector();
            let sv_opt = if sv.is_empty() { None } else { Some(sv) };
            let mut visitor = FileStatsVisitor::new(sv_opt, true, &mut histogram);
            visitor.visit_rows_of(filtered_batch.data())?;
            gross_remove_files += visitor.count;
            gross_remove_bytes += visitor.total_size;
        }

        Ok(FileStatsDelta {
            gross_add_files,
            gross_remove_files,
            gross_add_bytes,
            gross_remove_bytes,
            net_histogram: histogram,
        })
    }
}

fn checked_net(added: u64, removed: u64) -> Option<i64> {
    i64::try_from(i128::from(added) - i128::from(removed)).ok()
}

/// Read a file `size` (a non-negative byte count stored as `i64`) as `u64`, erroring on a
/// negative size (corrupt input).
pub(crate) fn size_to_u64(size: i64) -> KernelResult<u64> {
    u64::try_from(size).map_err(|_| {
        KernelError::internal_error(format!("File size must be non-negative, got {size}"))
    })
}

/// Visitor that extracts the `size` column from file metadata and updates a shared histogram.
///
/// `is_remove` selects whether each visited row is inserted into (add) or removed from (remove)
/// the shared delta histogram. `count`/`total_size` always accumulate gross magnitude; the
/// add/remove direction is the caller's to track.
///
/// Accepts an optional selection vector to filter which rows are visited. AddFiles pass `None`
/// (count every row); RemoveFiles may pass `Some(sv)` from [`FilteredEngineData`] to skip rows
/// that are not actually being removed.
struct FileStatsVisitor<'sv, 'h> {
    /// Optional selection vector. When `Some`, only rows marked `true` are counted. Rows beyond
    /// the SV length are implicitly selected.
    selection_vector: Option<&'sv [bool]>,
    /// Offset into the selection vector, tracking position across multiple visit calls.
    offset: usize,
    /// Whether visited rows are removed from (vs added to) the histogram.
    is_remove: bool,
    /// Count of files visited.
    count: u64,
    /// Total bytes of files visited.
    total_size: u64,
    /// Shared histogram that all visitors (add and remove) write to. Set to `None` if a bin
    /// overflows.
    histogram: &'h mut Option<FileSizeHistogram>,
}

impl<'sv, 'h> FileStatsVisitor<'sv, 'h> {
    fn new(
        selection_vector: Option<&'sv [bool]>,
        is_remove: bool,
        histogram: &'h mut Option<FileSizeHistogram>,
    ) -> Self {
        Self {
            selection_vector,
            offset: 0,
            is_remove,
            count: 0,
            total_size: 0,
            histogram,
        }
    }
}

impl RowVisitor for FileStatsVisitor<'_, '_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| (vec![column_name!("size")], vec![DataType::LONG]).into());
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        require!(
            getters.len() == 1,
            KernelError::InternalError(format!(
                "Wrong number of FileStatsVisitor getters: {}",
                getters.len()
            ))
        );
        for i in 0..row_count {
            let selected = match self.selection_vector {
                Some(sv) => sv.get(self.offset + i).copied().unwrap_or(true),
                None => true,
            };
            if selected {
                let size: i64 = getters[0].get(i, "size")?;
                self.count += 1;
                self.total_size += size_to_u64(size)?;
                if let Some(histogram) = self.histogram.as_mut() {
                    let result = if self.is_remove {
                        histogram.remove(size)
                    } else {
                        histogram.insert(size)
                    };
                    if let Err(e) = result {
                        warn!("Dropping file size histogram: {e}");
                        *self.histogram = None;
                    }
                }
            }
        }
        self.offset += row_count;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use test_utils::{IntoArray, generate_batch};

    use super::*;
    use crate::engine::arrow_data::ArrowEngineData;

    fn size_batch(sizes: Vec<i64>) -> Box<dyn EngineData> {
        let batch = generate_batch(vec![("size", sizes.into_arrow_array())]).unwrap();
        Box::new(ArrowEngineData::new(batch))
    }

    struct TryComputeCase {
        add_batches: Vec<Vec<i64>>,
        remove_batches: Vec<Vec<i64>>,
        expected_net_files: i64,
        expected_net_bytes: i64,
    }

    #[rstest]
    #[case::empty(TryComputeCase {
        add_batches: vec![],
        remove_batches: vec![],
        expected_net_files: 0,
        expected_net_bytes: 0,
    })]
    #[case::adds_only(TryComputeCase {
        add_batches: vec![vec![100, 200, 300]],
        remove_batches: vec![],
        expected_net_files: 3,
        expected_net_bytes: 600, // 600 = 100 + 200 + 300
    })]
    #[case::multiple_add_batches(TryComputeCase {
        add_batches: vec![vec![100, 200], vec![300, 400, 500]],
        remove_batches: vec![],
        expected_net_files: 5,
        expected_net_bytes: 1500, // 1500 = 100 + 200 + 300 + 400 + 500
    })]
    #[case::removes_only(TryComputeCase {
        add_batches: vec![],
        remove_batches: vec![vec![500, 700]],
        expected_net_files: -2,
        expected_net_bytes: -1200, // -1200 = -(500 + 700)
    })]
    #[case::adds_and_removes(TryComputeCase {
        add_batches: vec![vec![100, 200], vec![300, 400]],
        remove_batches: vec![vec![500], vec![600, 700]],
        expected_net_files: 1,
        expected_net_bytes: -800, // -800 = (100 + 200 + 300 + 400) -(500 + 600 + 700)
    })]
    fn test_try_compute(#[case] case: TryComputeCase) {
        let adds: Vec<_> = case.add_batches.into_iter().map(size_batch).collect();
        let removes: Vec<_> = case
            .remove_batches
            .into_iter()
            .map(|sizes| FilteredEngineData::with_all_rows_selected(size_batch(sizes)))
            .collect();
        let stats = FileStatsDelta::try_compute_for_txn(&adds, &removes, None).unwrap();
        assert_eq!(stats.net_files(), Some(case.expected_net_files));
        assert_eq!(stats.net_bytes(), Some(case.expected_net_bytes));
    }

    #[test]
    fn test_with_selection_vectors() {
        // Multiple add batches + multiple remove batches with mixed SV scenarios
        let adds = vec![size_batch(vec![100, 200]), size_batch(vec![300])];
        let removes = vec![
            // First remove batch: all rows selected (no SV)
            FilteredEngineData::with_all_rows_selected(size_batch(vec![400, 500])),
            // Second remove batch: partial selection (600 skipped)
            FilteredEngineData::try_new(size_batch(vec![600, 700, 800]), vec![false, true, true])
                .unwrap(),
        ];
        let stats = FileStatsDelta::try_compute_for_txn(&adds, &removes, None).unwrap();
        // adds: 3 files, 600 bytes (100 + 200 + 300)
        // removes: 4 files, 2400 bytes (400 + 500 + 700 + 800)
        assert_eq!(stats.net_files(), Some(-1)); // 3 - 4
        assert_eq!(stats.net_bytes(), Some(-1800)); // 600 - 2400
        assert_eq!(stats.gross_add_files, 3);
        assert_eq!(stats.gross_remove_files, 4);
        assert_eq!(stats.gross_add_bytes, 600);
        assert_eq!(stats.gross_remove_bytes, 2400);
    }

    #[test]
    fn try_compute_builds_delta_histogram_from_add_and_remove_sizes() {
        let adds = vec![size_batch(vec![100, 200, 300])];
        let removes = vec![FilteredEngineData::with_all_rows_selected(size_batch(
            vec![500, 700],
        ))];
        let stats = FileStatsDelta::try_compute_for_txn(&adds, &removes, None).unwrap();

        // All sizes < 8KB so they all land in bin 0. Net: 3 adds - 2 removes = 1 file,
        // 600 - 1200 = -600 bytes.
        let delta = stats.net_histogram.unwrap();
        assert_eq!(delta.file_counts[0], 1);
        assert_eq!(delta.total_bytes[0], -600);
    }

    #[test]
    fn try_compute_empty_batches_produce_zero_histogram() {
        let adds: [Box<dyn EngineData>; 0] = [];
        let removes: [FilteredEngineData; 0] = [];
        let stats = FileStatsDelta::try_compute_for_txn(&adds, &removes, None).unwrap();
        let delta = stats.net_histogram.unwrap();
        assert!(delta.file_counts.iter().all(|&c| c == 0));
        assert!(delta.total_bytes.iter().all(|&b| b == 0));
    }

    #[test]
    fn try_compute_histogram_with_selection_vectors() {
        let adds = vec![size_batch(vec![100, 200])];
        let removes = vec![
            FilteredEngineData::try_new(
                size_batch(vec![300, 400, 500]),
                vec![true, false, true], // 300 selected, 400 skipped, 500 selected
            )
            .unwrap(),
        ];
        let stats = FileStatsDelta::try_compute_for_txn(&adds, &removes, None).unwrap();

        // Net bin 0: 2 adds - 2 removes = 0 files, 300 - 800 = -500 bytes
        let delta = stats.net_histogram.unwrap();
        assert_eq!(delta.file_counts[0], 0);
        assert_eq!(delta.total_bytes[0], -500);
    }

    #[test]
    fn try_compute_with_custom_boundaries_uses_them() {
        // Custom 3-bin histogram: [0, 200) [200, 1000) [1000, inf)
        let boundaries: &[i64] = &[0, 200, 1000];
        let adds = vec![size_batch(vec![50, 300, 1500])];
        let removes = vec![FilteredEngineData::with_all_rows_selected(size_batch(
            vec![100, 500],
        ))];
        let stats = FileStatsDelta::try_compute_for_txn(&adds, &removes, Some(boundaries)).unwrap();

        let delta = stats.net_histogram.unwrap();
        assert_eq!(delta.sorted_bin_boundaries, vec![0, 200, 1000]);
        // Net per bin: (1-1, 1-1, 1-0) = (0, 0, 1)
        assert_eq!(delta.file_counts, vec![0, 0, 1]);
        // Net per bin: (50-100, 300-500, 1500-0) = (-50, -200, 1500)
        assert_eq!(delta.total_bytes, vec![-50, -200, 1500]);
    }

    #[test]
    fn try_compute_with_custom_boundaries_produces_mergeable_histogram() {
        // Build a base histogram with custom boundaries, then verify delta merges correctly.
        let boundaries = vec![0, 200, 1000];
        let mut base = FileSizeHistogram::create_empty_with_boundaries(boundaries.clone()).unwrap();
        base.insert(150).unwrap(); // bin 0
        base.insert(500).unwrap(); // bin 1

        let adds = vec![size_batch(vec![100, 300])];
        let removes = vec![FilteredEngineData::with_all_rows_selected(size_batch(
            vec![150],
        ))];
        let stats =
            FileStatsDelta::try_compute_for_txn(&adds, &removes, Some(&boundaries)).unwrap();

        let delta = stats.net_histogram.unwrap();
        let merged = base.try_apply_delta(&delta).unwrap();
        assert_eq!(merged.file_counts, vec![1, 2, 0]); // (1+1-1), (1+1-0), (0+0-0)
        assert_eq!(merged.total_bytes, vec![100, 800, 0]); // (150+100-150), (500+300-0)
    }

    #[test]
    fn try_compute_drops_histogram_on_bin_overflow() {
        let adds = vec![size_batch(vec![i64::MAX, i64::MAX])];
        let removes: [FilteredEngineData; 0] = [];
        let stats = FileStatsDelta::try_compute_for_txn(&adds, &removes, None).unwrap();
        assert_eq!(stats.net_histogram, None);
        assert_eq!(stats.net_files(), Some(2));
        assert_eq!(stats.net_bytes(), None);
    }

    #[rstest]
    #[case::fits_after_subtraction(i64::MAX as u64 + 1, 1, Some(i64::MAX))]
    #[case::min(0, i64::MAX as u64 + 1, Some(i64::MIN))]
    #[case::too_large(i64::MAX as u64 + 1, 0, None)]
    #[case::too_small(0, i64::MAX as u64 + 2, None)]
    fn net_totals_are_checked(
        #[case] added: u64,
        #[case] removed: u64,
        #[case] expected: Option<i64>,
    ) {
        let stats = FileStatsDelta {
            gross_add_files: added,
            gross_remove_files: removed,
            gross_add_bytes: added,
            gross_remove_bytes: removed,
            net_histogram: None,
        };
        assert_eq!(stats.net_files(), expected);
        assert_eq!(stats.net_bytes(), expected);
    }

    #[test]
    fn accumulate_drops_histogram_on_bin_overflow() {
        let histogram =
            |bytes| FileSizeHistogram::try_new(vec![0, 100], vec![0, 1], vec![0, bytes]).unwrap();
        let mut target = FileStatsDelta {
            gross_add_files: 1,
            gross_add_bytes: i64::MAX as u64,
            net_histogram: Some(histogram(i64::MAX)),
            ..Default::default()
        };
        let source = FileStatsDelta {
            gross_add_files: 1,
            gross_add_bytes: 100,
            net_histogram: Some(histogram(100)),
            ..Default::default()
        };
        target.accumulate(&source);
        assert_eq!(target.net_histogram, None);
        assert_eq!(target.gross_add_files, 2);
        assert_eq!(target.gross_add_bytes, i64::MAX as u64 + 100);
    }
}
