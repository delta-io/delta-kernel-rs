//! Conflict detection for a transaction T that lost a commit race.
//!
//! This module needs the `occ` feature. The feature enables `delta_kernel/declarative-plans`, so
//! the build runs `protoc` and `prost-build`. The plan executor must run the `ScanJson`, `Project`
//! and `Aggregate` nodes that the winner summary plan uses.

// Only the tests use the items below until `detect_conflicts` exists.
#[cfg(test)]
mod winner_check_plan;

#[cfg(test)]
mod tests;

#[cfg(test)]
use delta_kernel::committer::WinningCommits;
#[cfg(test)]
use delta_kernel::engine_data::RowVisitor;
#[cfg(test)]
use delta_kernel::expressions::Scalar;
#[cfg(test)]
use delta_kernel::plans::{Operation, PlanBuilder, PlanResult};
#[cfg(test)]
use delta_kernel::schema::DataType;
#[cfg(test)]
use delta_kernel::transaction::conflict_view::column::{
    ACTION_COUNT, COMMIT_INFO_COUNT, IS_BLIND_APPEND, IS_MANIFEST_COMMIT, OPERATION, VERSION,
};
#[cfg(test)]
use delta_kernel::{KernelError, KernelResult, Version};
#[cfg(test)]
use winner_check_plan::{WinnerSummary, read_winner_summaries};

/// Visits every batch of a plan result with one visitor.
#[cfg(test)]
fn visit_batches<V: RowVisitor + Default>(result: PlanResult) -> KernelResult<V> {
    let mut visitor = V::default();
    for batch in result.into_data()? {
        visitor.visit_rows_of(batch?.as_ref())?;
    }
    Ok(visitor)
}

#[cfg(test)]
fn to_version(version: i64) -> KernelResult<Version> {
    Version::try_from(version)
        .map_err(|_| KernelError::internal_error(format!("Negative winner version {version}")))
}
