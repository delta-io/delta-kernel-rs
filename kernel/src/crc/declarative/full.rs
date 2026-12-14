//! The full CRC aggregates live adds by file size and deletion vector cardinality.

use super::common::{
    DV_BUCKET, DV_CARDINALITY, KIND, SIZE_BUCKET, append_buckets, file_aggregates, kind, live_adds,
};
use super::plan_result::{DeclarativeCrcPlanResult, file_stats_delta};
use super::{CrcTarget, default_size_boundaries};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::ADD_NAME;
use crate::actions::fields::{CARDINALITY, DELETION_VECTOR, OPERATION, SIZE};
use crate::crc::Crc;
use crate::expressions::{Expression as Expr, col, column_name, lit, null_lit};
use crate::plans::{PlanBuilder, PlanExecutorExt};
use crate::schema::{DataType, StructField, schema_ref};
use crate::snapshot::Snapshot;
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult};

pub(super) fn plan(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<PlanBuilder> {
    let segment = snapshot.log_segment();
    if segment.checkpoint_version.is_none() {
        let first = segment.listed.ascending_commit_files.first();
        require!(
            first.is_some_and(|commit| commit.version == 0),
            KernelError::MissingVersion(0)
        );
    }
    live_adds(snapshot, engine)?
        .project(
            Expr::struct_from([
                lit(kind::ADD),
                col!(ADD_NAME, SIZE),
                col!(ADD_NAME, DELETION_VECTOR, CARDINALITY),
                null_lit(DataType::STRING),
            ]),
            schema_ref! {
                nullable KIND: LONG,
                nullable SIZE: LONG,
                nullable DV_CARDINALITY: LONG,
                nullable OPERATION: STRING,
            },
        )?
        .project_patch(|patch| append_buckets(patch, &default_size_boundaries()))?
        .aggregate_by(
            [
                column_name!(KIND),
                column_name!(SIZE_BUCKET),
                column_name!(DV_BUCKET),
            ],
            file_aggregates,
        )
}

/// The CRC at `snapshot`'s version. A live file with a missing or negative size or cardinality
/// makes the file statistics [`Indeterminate`](crate::crc::FileStatsState::Indeterminate) with the
/// reason. The plan doesn't read transactions or domains, so the CRC omits them.
pub(crate) fn build_crc(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<Crc> {
    let executor = engine.require_plan_executor()?;
    // Only incremental plans group by version. Pad the full result for the shared decoder
    // without changing the schema returned by full_crc_plan.
    let plan = plan(snapshot, engine)?
        .project_patch(|patch| {
            patch.insert_after(
                DV_BUCKET,
                StructField::nullable(VERSION, DataType::LONG),
                null_lit(DataType::LONG),
            )
        })?
        .build()?;
    let mut rows: Vec<DeclarativeCrcPlanResult> = executor.execute_plan_into(plan)?;
    rows.retain(|row| row.kind.is_some());
    let mut delta = CrcTarget::from_snapshot(snapshot, engine)?.into_delta();
    if let Some(reason) = rows
        .iter()
        .find_map(DeclarativeCrcPlanResult::invalid_file_stats)
    {
        delta.invalid_file_stats = Some(reason.to_owned());
    } else {
        delta.file_stats = file_stats_delta(&rows, &[], Some(&default_size_boundaries()))?;
        delta.is_incremental_safe = true;
    }
    let crc = delta
        .into_complete_crc(snapshot.version())
        .ok_or_else(|| KernelError::internal_error("Missing CRC protocol or metadata"))?;
    crc.validate()?;
    Ok(crc)
}
