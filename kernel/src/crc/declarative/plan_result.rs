//! Typed rows decoded by [`PlanExecutorExt::execute_plan_into`].
//!
//! [`PlanExecutorExt::execute_plan_into`]: crate::plans::PlanExecutorExt::execute_plan_into

use delta_kernel_derive::{ToSchema, TryFromStructData};

use crate::crc::{DeletionVectorStatsDelta, FileSizeHistogram, FileStatsDelta};
use crate::{KernelError, KernelResult, Version};

/// One group of file actions or one commit's `commitInfo` operation.
#[derive(ToSchema, TryFromStructData)]
pub(super) struct DeclarativeCrcPlanResult {
    pub(super) kind: Option<i64>,
    pub(super) size_bucket: Option<i64>,
    pub(super) dv_bucket: Option<i64>,
    version: Option<i64>,
    files: i64,
    bytes: Option<i64>,
    deleted_rows: Option<i64>,
    pub(super) operation: Option<String>,
}

impl DeclarativeCrcPlanResult {
    pub(super) fn commit_version(&self) -> KernelResult<Version> {
        let version = self
            .version
            .ok_or_else(|| KernelError::missing_data("Missing CRC commit version"))?;
        Version::try_from(version)
            .map_err(|_| KernelError::internal_error("negative commit version"))
    }

    pub(super) fn invalid_file_stats(&self) -> Option<&'static str> {
        if self.size_bucket.is_none_or(|bin| bin < 0) {
            Some("a live file has a missing or negative size")
        } else if self.dv_bucket == Some(-1) {
            Some("a live file has a deletion vector with a negative cardinality")
        } else {
            None
        }
    }
}

/// Folds the size and DV buckets into independent histograms. A full plan has only adds.
pub(super) fn file_stats_delta(
    added: &[DeclarativeCrcPlanResult],
    removed: &[DeclarativeCrcPlanResult],
    size_boundaries: Option<&[i64]>,
) -> KernelResult<FileStatsDelta> {
    let mut histogram = size_boundaries
        .map(|boundaries| FileSizeHistogram::create_empty_with_boundaries(boundaries.to_vec()))
        .transpose()?;
    let mut dv = DeletionVectorStatsDelta::default();
    let mut delta = FileStatsDelta::default();
    for (rows, sign) in [(added, 1i64), (removed, -1i64)] {
        let (mut files, mut bytes) = (0i64, 0i64);
        for row in rows {
            let count = non_negative(row.files)?;
            let size = non_negative(row.bytes.unwrap_or(0))?;
            add_checked(&mut files, count)?;
            add_checked(&mut bytes, size)?;
            if let Some(histogram) = &mut histogram {
                add_to_bin(&mut histogram.file_counts, row.size_bucket, sign * count)?;
                add_to_bin(&mut histogram.total_bytes, row.size_bucket, sign * size)?;
            }
            // Files without a DV belong to bin zero but don't count towards the DV total.
            add_to_bin(
                &mut dv.net_histogram,
                row.dv_bucket.or(Some(0)),
                sign * count,
            )?;
            if row.dv_bucket.is_some() {
                add_checked(&mut dv.net_deletion_vectors, sign * count)?;
                let deleted = non_negative(row.deleted_rows.unwrap_or(0))?;
                add_checked(&mut dv.net_deleted_records, sign * deleted)?;
            }
        }
        if sign > 0 {
            (delta.gross_add_files, delta.gross_add_bytes) = (files as u64, bytes as u64);
        } else {
            (delta.gross_remove_files, delta.gross_remove_bytes) = (files as u64, bytes as u64);
        }
    }
    delta.net_histogram = histogram;
    delta.deletion_vector_stats = Some(dv);
    Ok(delta)
}

fn add_to_bin(bins: &mut [i64], index: Option<i64>, value: i64) -> KernelResult<()> {
    let bin = index
        .and_then(|index| usize::try_from(index).ok())
        .and_then(|index| bins.get_mut(index))
        .ok_or_else(|| KernelError::internal_error("CRC bin out of range"))?;
    add_checked(bin, value)
}

fn add_checked(total: &mut i64, value: i64) -> KernelResult<()> {
    *total = total.checked_add(value).ok_or_else(overflow)?;
    Ok(())
}

// A negative sum of non-negative values means the executor wrapped.
fn non_negative(value: i64) -> KernelResult<i64> {
    if value < 0 {
        Err(overflow())
    } else {
        Ok(value)
    }
}

fn overflow() -> KernelError {
    KernelError::ChecksumWriteUnsupported(
        "Cannot resolve a CRC to write: the table's file statistics overflow".to_owned(),
    )
}
