//! The full CRC aggregates live adds by file size and deletion vector cardinality.

use super::all_files::{self, REMOVED_FILE_TYPE, full_plan_collects};
use super::common::{
    DV_BUCKET, DV_CARDINALITY, KIND, SIZE_BUCKET, append_buckets, append_file_entries,
    crc_aggregates, kind, live_actions,
};
use super::plan_result::{self, DeclarativeCrcPlanResult, PlanRows, file_stats_delta};
use super::{CrcLimits, CrcTarget, default_size_boundaries};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::fields::{APP_ID, CARDINALITY, DELETION_VECTOR, DOMAIN, OPERATION, PATH, SIZE};
use crate::actions::{ADD_NAME, DOMAIN_METADATA_NAME, SET_TRANSACTION_NAME};
use crate::crc::{Crc, DomainMetadataState, SetTransactionState};
use crate::expressions::{Expression as Expr, col, column_name, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::schema::{DataType, StructField};
use crate::snapshot::Snapshot;
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult};

pub(super) fn plan(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    limits: &CrcLimits,
) -> KernelResult<PlanBuilder> {
    let segment = snapshot.log_segment();
    if segment.checkpoint_version.is_none() {
        let first = segment.listed.ascending_commit_files.first();
        require!(
            first.is_some_and(|commit| commit.version == 0),
            KernelError::MissingVersion(0)
        );
    }
    let checkpoint = snapshot.checkpoint_info(engine)?;
    let collect_files = full_plan_collects(snapshot, checkpoint.as_deref(), limits);
    let kind = Expr::case_when(
        [
            (col!(ADD_NAME, PATH).is_not_null(), lit(kind::ADD)),
            (
                col!(SET_TRANSACTION_NAME, APP_ID).is_not_null(),
                lit(kind::TXN),
            ),
            (
                col!(DOMAIN_METADATA_NAME, DOMAIN).is_not_null(),
                lit(kind::DOMAIN),
            ),
        ],
        null_lit(DataType::LONG),
    );
    live_actions(snapshot, checkpoint, collect_files)?
        .project_patch(|patch| {
            let patch = patch
                .append(StructField::nullable(KIND, DataType::LONG), kind)
                .append(
                    StructField::nullable(SIZE, DataType::LONG),
                    col!(ADD_NAME, SIZE),
                )
                .append(
                    StructField::nullable(DV_CARDINALITY, DataType::LONG),
                    col!(ADD_NAME, DELETION_VECTOR, CARDINALITY),
                )
                .append(
                    StructField::nullable(OPERATION, DataType::STRING),
                    null_lit(DataType::STRING),
                );
            if collect_files {
                append_file_entries(patch, null_lit(REMOVED_FILE_TYPE.clone()))
            } else {
                patch
            }
        })?
        .project_patch(|patch| append_buckets(patch, &default_size_boundaries()))?
        .aggregate_by(
            [
                column_name!(KIND),
                column_name!(SIZE_BUCKET),
                column_name!(DV_BUCKET),
            ],
            |aggregate| crc_aggregates(aggregate, limits, collect_files),
        )
}

/// The CRC at `snapshot`'s version. A live file with a missing or negative size or cardinality
/// makes the file statistics [`Indeterminate`](crate::crc::FileStatsState::Indeterminate) with the
/// reason.
pub(crate) fn build_crc(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    limits: &CrcLimits,
) -> KernelResult<Crc> {
    let PlanRows {
        mut rows,
        txns,
        domains,
        files,
    } = execute(snapshot, engine, limits)?;
    rows.retain(|row| row.kind == Some(kind::ADD));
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
    let mut crc = delta
        .into_complete_crc(snapshot.version())
        .ok_or_else(|| KernelError::internal_error("Missing CRC protocol or metadata"))?;
    if !txns.dropped {
        crc.set_transaction_state =
            SetTransactionState::try_complete(txns.entries.into_iter().map(|(_, txn)| txn))?;
    }
    if !domains.dropped {
        crc.domain_metadata_state = DomainMetadataState::try_complete(
            domains.entries.into_iter().map(|(_, domain)| domain),
        )?;
    }
    limits.apply(&mut crc);
    let all_files = files.and_then(|files| {
        let added = files.added;
        (!added.dropped && added.entries.len() <= limits.all_files).then(|| {
            let mut adds: Vec<_> = added.entries.into_iter().map(|(_, add)| add).collect();
            adds.sort_by(|a, b| a.path.cmp(&b.path));
            adds
        })
    });
    all_files::attach(&mut crc, all_files);
    crc.validate()?;
    Ok(crc)
}

pub(super) fn execute(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    limits: &CrcLimits,
) -> KernelResult<PlanRows> {
    let executor = engine.require_plan_executor()?;
    // Only incremental plans group by version. Pad the full result for the shared decoder
    // without changing the schema returned by full_crc_plan.
    let plan = plan(snapshot, engine, limits)?
        .project_patch(|patch| {
            patch.insert_after(
                DV_BUCKET,
                StructField::nullable(VERSION, DataType::LONG),
                null_lit(DataType::LONG),
            )
        })?
        .build()?;
    plan_result::execute(executor.as_ref(), plan)
}
