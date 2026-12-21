//! The full CRC aggregates the live actions in three branches over the same rows: the adds by
//! file-size bin, the adds by deleted-record bin, and the transactions and domains into bounded
//! lists.

use super::common::{
    DV_CARDINALITY, KIND, OUTPUT, file_stats_branches, is_kind, kind, list_branch, live_actions,
    onto,
};
use super::plan_result::{self, DeclarativeCrcPlanResult, PlanRows, file_stats_delta};
use super::{CrcLimits, CrcTarget, all_files, default_size_boundaries};
use crate::actions::fields::{APP_ID, CARDINALITY, DELETION_VECTOR, DOMAIN, PATH, SIZE};
use crate::actions::{ADD_NAME, DOMAIN_METADATA_NAME, SET_TRANSACTION_NAME};
use crate::crc::{Crc, DomainMetadataState, SetTransactionState};
use crate::expressions::{Expression as Expr, col, lit, null_lit};
use crate::plans::{Plan, PlanBuilder};
use crate::schema::{DataType, StructField};
use crate::snapshot::Snapshot;
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult};

pub(super) fn plan(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    limits: &CrcLimits,
) -> KernelResult<Plan> {
    let segment = snapshot.log_segment();
    if segment.checkpoint_version.is_none() {
        let first = segment.listed.ascending_commit_files.first();
        require!(
            first.is_some_and(|commit| commit.version == 0),
            KernelError::MissingVersion(0)
        );
    }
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
    let rows =
        live_actions(snapshot, snapshot.checkpoint_info(engine)?)?.project_patch(|patch| {
            patch
                .append(StructField::nullable(KIND, DataType::LONG), kind)
                .append(
                    StructField::nullable(SIZE, DataType::LONG),
                    col!(ADD_NAME, SIZE),
                )
                .append(
                    StructField::nullable(DV_CARDINALITY, DataType::LONG),
                    col!(ADD_NAME, DELETION_VECTOR, CARDINALITY),
                )
        })?;
    let [sizes, deletion_vectors] = file_stats_branches(
        rows.clone().filter(is_kind(&[kind::ADD]))?,
        &default_size_boundaries(),
        None,
        &OUTPUT,
        &[],
    )?;
    let lists = list_branch(rows, false, limits)?;
    PlanBuilder::union_all([
        sizes,
        deletion_vectors,
        onto(lists, &OUTPUT, &[(KIND, lit(kind::LISTS))])?,
    ])?
    .build()
}

/// The CRC at `snapshot`'s version. A live file with a missing or negative size or cardinality
/// makes the file statistics [`Indeterminate`](crate::crc::FileStatsState::Indeterminate) with the
/// reason.
pub(crate) fn build_crc(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    limits: &CrcLimits,
) -> KernelResult<Crc> {
    let executor = engine.require_plan_executor()?;
    let PlanRows {
        mut rows,
        txns,
        domains,
        ..
    } = plan_result::execute(executor.as_ref(), plan(snapshot, engine, limits)?, limits)?;
    rows.retain(|row| row.kind == Some(kind::ADD));
    let target = CrcTarget::from_snapshot(snapshot, engine)?;
    let version = target.version;
    let mut delta = target.into_delta();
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
        .into_complete_crc(version)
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
    // The plan collects no files, so only a table without files gets `allFiles`.
    all_files::attach(&mut crc, None);
    crc.validate()?;
    Ok(crc)
}
