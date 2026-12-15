//! Helpers shared by the full and incremental CRC plans.

use std::sync::Arc;

use super::CrcLimits;
use super::all_files::{ADDED_FILE_TYPE, REMOVED_FILE_TYPE, added_file_entry};
use crate::KernelResult;
use crate::action_reconciliation::calculate_transaction_expiration_timestamp;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{MetadataPlanner, non_content_retention_predicate};
use crate::actions::{ADD_NAME, DOMAIN_METADATA_NAME, SET_TRANSACTION_NAME, fields};
use crate::checkpoint::CheckpointInfo;
use crate::crc::DeletedRecordCountsHistogram;
use crate::expressions::{Expression as Expr, col, column_name, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::{Agg, AggregateBuilder};
use crate::scan::StatsOptions;
use crate::schema::{DataType, StructField};
use crate::snapshot::Snapshot;
use crate::struct_patch::ProjectionStructPatchBuilder;

pub(super) const KIND: &str = "kind";
pub(super) const DV_CARDINALITY: &str = "dvCardinality";
pub(super) const SIZE_BUCKET: &str = "sizeBucket";
pub(super) const DV_BUCKET: &str = "dvBucket";
pub(super) const TXNS: &str = "txns";
pub(super) const DOMAINS: &str = "domains";
pub(super) const ADDED_FILES: &str = "addedFiles";
pub(super) const REMOVED_FILES: &str = "removedFiles";
const ADDED_FILE: &str = "addedFile";
const REMOVED_FILE: &str = "removedFile";

/// The `add` fields the CRC reads: file identity, size and DV cardinality.
const FILE_FIELDS: [&str; 3] = [fields::PATH, fields::SIZE, fields::DELETION_VECTOR];

/// The `kind` codes of the plans' rows.
pub(crate) mod kind {
    pub(crate) const ADD: i64 = 1;
    pub(crate) const REMOVE: i64 = 2;
    /// A `commitInfo` whose operation has a known file statistics policy.
    pub(crate) const COMMIT: i64 = 3;
    /// A `commitInfo` whose operation has no known file statistics policy.
    pub(crate) const UNKNOWN_COMMIT: i64 = 4;
    pub(crate) const TXN: i64 = 5;
    pub(crate) const DOMAIN: i64 = 6;
}

/// Reconcile before filtering expired transactions and removed domains, as checkpoints do.
pub(super) fn live_actions(
    snapshot: &Snapshot,
    checkpoint: Option<Arc<CheckpointInfo>>,
    whole_adds: bool,
) -> KernelResult<PlanBuilder> {
    let txn_cutoff = calculate_transaction_expiration_timestamp(snapshot.table_properties())?;
    let actions = ActionSet {
        live_adds: true,
        transactions: true,
        domain_metadata: true,
        ..Default::default()
    };
    let planner = MetadataPlanner::new(
        snapshot.log_segment(),
        actions,
        /* use_compactions */ false,
    );
    let planner = if whole_adds {
        planner.with_stats(StatsOptions::json_only())
    } else {
        planner
            .with_add_fields(&FILE_FIELDS)
            .with_stats(StatsOptions::none())
    };
    planner
        .with_checkpoint_info(checkpoint)
        .replay()?
        .filter(non_content_retention_predicate(txn_cutoff))
}

pub(super) fn append_buckets<'a>(
    patch: ProjectionStructPatchBuilder<'a>,
    size_boundaries: &[i64],
) -> ProjectionStructPatchBuilder<'a> {
    patch
        .append(
            StructField::nullable(SIZE_BUCKET, DataType::LONG),
            bin_expr(col!(fields::SIZE), size_boundaries),
        )
        .append(
            StructField::nullable(DV_BUCKET, DataType::LONG),
            bin_expr(
                col!(DV_CARDINALITY),
                &DeletedRecordCountsHistogram::BIN_BOUNDARIES,
            ),
        )
}

pub(super) fn append_file_entries(
    patch: ProjectionStructPatchBuilder<'_>,
    removed: Expr,
) -> ProjectionStructPatchBuilder<'_> {
    patch
        .append(
            StructField::nullable(ADDED_FILE, ADDED_FILE_TYPE.clone()),
            added_file_entry(col!(ADD_NAME, fields::PATH).is_not_null()),
        )
        .append(
            StructField::nullable(REMOVED_FILE, REMOVED_FILE_TYPE.clone()),
            removed,
        )
}

pub(super) fn file_aggregates(aggregate: AggregateBuilder) -> AggregateBuilder {
    aggregate
        .aggregate_as(Agg::count_star(), "files")
        .aggregate_as(Agg::sum(column_name!(fields::SIZE)), "bytes")
        .aggregate_as(Agg::sum(column_name!(DV_CARDINALITY)), "deletedRows")
        .first_non_null(column_name!(fields::OPERATION))
}

pub(super) fn crc_aggregates(
    aggregate: AggregateBuilder,
    limits: &CrcLimits,
    collect_files: bool,
) -> AggregateBuilder {
    let aggregate = file_aggregates(aggregate)
        .aggregate_as(
            Agg::collect_list(
                column_name!(SET_TRANSACTION_NAME),
                cap(limits.set_transactions),
            ),
            TXNS,
        )
        .aggregate_as(
            Agg::collect_list(
                column_name!(DOMAIN_METADATA_NAME),
                cap(limits.domain_metadata),
            ),
            DOMAINS,
        );
    if !collect_files {
        return aggregate;
    }
    let limit = cap(limits.all_files);
    aggregate
        .aggregate_as(
            Agg::collect_list(column_name!(ADDED_FILE), limit),
            ADDED_FILES,
        )
        .aggregate_as(
            Agg::collect_list(column_name!(REMOVED_FILE), limit),
            REMOVED_FILES,
        )
}

// One extra entry distinguishes an exact fit from an over-limit list.
fn cap(limit: usize) -> u32 {
    u32::try_from(limit.saturating_add(1)).unwrap_or(u32::MAX)
}

/// Binary search using nested CASE WHENs. Returns the largest `i` with `boundaries[i] <= value`,
/// -1 below the first boundary, and NULL for a NULL `value`.
pub(crate) fn bin_expr(value: Expr, boundaries: &[i64]) -> Expr {
    let Some(&first) = boundaries.first() else {
        return null_lit(DataType::LONG);
    };
    Expr::case_when(
        [
            (value.clone().is_null(), null_lit(DataType::LONG)),
            (value.clone().lt(lit(first)), lit(-1i64)),
        ],
        bin_search(&value, boundaries, 0, boundaries.len() - 1),
    )
}

/// The bucket of a non-NULL `value` at or above the first boundary, among buckets `low..=high`.
fn bin_search(value: &Expr, boundaries: &[i64], low: usize, high: usize) -> Expr {
    if low >= high {
        return lit(low as i64);
    }
    let middle = (low + high).div_ceil(2);
    Expr::case_when(
        [(
            value.clone().ge(lit(boundaries[middle])),
            bin_search(value, boundaries, middle, high),
        )],
        bin_search(value, boundaries, low, middle - 1),
    )
}
