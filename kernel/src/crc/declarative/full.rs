//! The full CRC aggregates live adds by file size and deletion vector cardinality.

use super::common::{
    DV_BUCKET, DV_CARDINALITY, KIND, SIZE_BUCKET, append_buckets, crc_aggregates, kind,
    live_actions,
};
use super::plan_result::{self, DeclarativeCrcPlanResult, PlanRows, file_stats_delta};
use super::{CrcLimits, CrcTarget, default_size_boundaries};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::fields::{APP_ID, CARDINALITY, DELETION_VECTOR, DOMAIN, OPERATION, PATH, SIZE};
use crate::actions::{
    ADD_NAME, DOMAIN_METADATA_FIELD, DOMAIN_METADATA_NAME, SET_TRANSACTION_FIELD,
    SET_TRANSACTION_NAME,
};
use crate::crc::{Crc, DomainMetadataState, SetTransactionState};
use crate::expressions::{Expression as Expr, col, column_name, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::schema::{DataType, StructField, schema_ref};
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
    live_actions(snapshot, engine)?
        .project(
            Expr::struct_from([
                Expr::case_when(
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
                ),
                col!(ADD_NAME, SIZE),
                col!(ADD_NAME, DELETION_VECTOR, CARDINALITY),
                null_lit(DataType::STRING),
                col!(SET_TRANSACTION_NAME),
                col!(DOMAIN_METADATA_NAME),
            ]),
            schema_ref! {
                nullable KIND: LONG,
                nullable SIZE: LONG,
                nullable DV_CARDINALITY: LONG,
                nullable OPERATION: STRING,
                (&SET_TRANSACTION_FIELD),
                (&DOMAIN_METADATA_FIELD),
            },
        )?
        .project_patch(|patch| append_buckets(patch, &default_size_boundaries()))?
        .aggregate_by(
            [
                column_name!(KIND),
                column_name!(SIZE_BUCKET),
                column_name!(DV_BUCKET),
            ],
            |aggregate| crc_aggregates(aggregate, limits),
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
