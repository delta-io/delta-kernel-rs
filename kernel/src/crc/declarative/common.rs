//! Helpers shared by the full and incremental CRC plans.

use std::sync::{Arc, LazyLock};

use super::all_files::{ADDED_FILE_TYPE, REMOVED_FILE_TYPE, added_file_entry};
use super::{CrcLimits, default_size_boundaries};
use crate::action_reconciliation::calculate_transaction_expiration_timestamp;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{
    MetadataPlanner, VERSION, non_content_retention_predicate,
};
use crate::actions::{
    ADD_NAME, DOMAIN_METADATA_NAME, DomainMetadata, SET_TRANSACTION_NAME, SetTransaction, fields,
};
use crate::checkpoint::CheckpointInfo;
use crate::crc::{Crc, DeletedRecordCountsHistogram};
use crate::expressions::{Expression as Expr, Predicate, col, column_name, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::Agg;
use crate::scan::StatsOptions;
use crate::schema::{ArrayType, DataType, SchemaRef, StructField, StructType, ToSchema as _};
use crate::snapshot::Snapshot;
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::{KernelError, KernelResult};

pub(super) const KIND: &str = "kind";
pub(super) const DV_CARDINALITY: &str = "dvCardinality";
pub(super) const SIZE_BUCKET: &str = "sizeBucket";
pub(super) const DV_BUCKET: &str = "dvBucket";
pub(super) const FILES: &str = "files";
pub(super) const BYTES: &str = "bytes";
pub(super) const DELETED_ROWS: &str = "deletedRows";
pub(super) const HISTOGRAM: &str = "histogram";
pub(super) const TXNS: &str = "txns";
pub(super) const DOMAINS: &str = "domains";
pub(super) const ADDED_FILES: &str = "addedFiles";
pub(super) const REMOVED_FILES: &str = "removedFiles";
const TXN_ENTRY: &str = "txnEntry";
const DOMAIN_ENTRY: &str = "domainEntry";

/// A `txns` entry: a `txn` action with its commit version, if known.
pub(super) static TXN_ENTRY_TYPE: LazyLock<StructType> = LazyLock::new(|| {
    StructType::new_unchecked([
        StructField::nullable(VERSION, DataType::LONG),
        StructField::nullable(SET_TRANSACTION_NAME, SetTransaction::to_schema()),
    ])
});

/// A `domains` entry: a `domainMetadata` action with its commit version, if known.
pub(super) static DOMAIN_ENTRY_TYPE: LazyLock<StructType> = LazyLock::new(|| {
    StructType::new_unchecked([
        StructField::nullable(VERSION, DataType::LONG),
        StructField::nullable(DOMAIN_METADATA_NAME, DomainMetadata::to_schema()),
    ])
});
const ADDED_FILE: &str = "addedFile";
const REMOVED_FILE: &str = "removedFile";

/// The `add` fields the CRC reads: file identity, size and DV cardinality.
const FILE_FIELDS: [&str; 3] = [fields::PATH, fields::SIZE, fields::DELETION_VECTOR];

/// The `kind` codes of the plans' rows.
pub(crate) mod kind {
    pub(crate) const ADD: i64 = 1;
    pub(crate) const REMOVE: i64 = 2;
    /// A commit's `operation` and its number of file actions.
    pub(crate) const COMMIT: i64 = 3;
    /// The row holding the `txns` and `domains` lists.
    pub(crate) const LISTS: i64 = 4;
    pub(crate) const TXN: i64 = 5;
    pub(crate) const DOMAIN: i64 = 6;
}

/// The `histogram` codes of file statistics rows. A row without one is a cell of both histograms.
pub(crate) mod histogram {
    /// A bin of the file-size histogram: `sizeBucket`, `files` and `bytes`.
    pub(crate) const SIZE: i64 = 1;
    /// A bin of the deleted-record histogram: `dvBucket`, `files`, `deletedRows` and, when
    /// collected, the group's `addedFiles` and `removedFiles`.
    pub(crate) const DV: i64 = 2;
}

/// The output of every CRC plan. Each branch of a plan fills its own columns and leaves the others
/// NULL, so the branches can be unioned:
///
/// - file statistics: `kind` (add or remove), the buckets, `files`, `bytes` and `deletedRows`, and
///   in `histogram` which histograms the row counts towards (see [`histogram`]);
/// - transactions and domains: one row of `kind` [`kind::LISTS`] with the `txns` and `domains`
///   lists, whose entries carry their commit version;
/// - commits (incremental only): `kind`, `version`, `operation`, and in `files` the commit's number
///   of file actions;
/// - with [`OUTPUT_WITH_FILES`], the deleted-record rows also hold the collected `addedFiles` and
///   `removedFiles`.
pub(super) static OUTPUT: LazyLock<SchemaRef> = LazyLock::new(|| output_schema(false));
pub(super) static OUTPUT_WITH_FILES: LazyLock<SchemaRef> = LazyLock::new(|| output_schema(true));

fn output_schema(with_files: bool) -> SchemaRef {
    let long = |name: &str| StructField::nullable(name, DataType::LONG);
    let list =
        |name: &str, element: DataType| StructField::nullable(name, ArrayType::new(element, false));
    let mut fields = vec![
        long(KIND),
        long(SIZE_BUCKET),
        long(DV_BUCKET),
        long(VERSION),
        long(FILES),
        long(BYTES),
        long(DELETED_ROWS),
        long(HISTOGRAM),
        StructField::nullable(fields::OPERATION, DataType::STRING),
        list(TXNS, TXN_ENTRY_TYPE.clone().into()),
        list(DOMAINS, DOMAIN_ENTRY_TYPE.clone().into()),
    ];
    if with_files {
        fields.push(list(ADDED_FILES, ADDED_FILE_TYPE.clone().into()));
        fields.push(list(REMOVED_FILES, REMOVED_FILE_TYPE.clone().into()));
    }
    Arc::new(StructType::new_unchecked(fields))
}

/// Projects `branch` onto `output`: columns `branch` has keep their values, `constants` set
/// others, and the rest are NULL.
pub(super) fn onto(
    branch: PlanBuilder,
    output: &SchemaRef,
    constants: &[(&str, Expr)],
) -> KernelResult<PlanBuilder> {
    let input = Arc::clone(branch.schema());
    let values = output.fields().map(|field| {
        let name = field.name().as_str();
        if let Some((_, value)) = constants.iter().find(|(constant, _)| *constant == name) {
            value.clone()
        } else if input.field(name).is_some() {
            Expr::column([name])
        } else {
            null_lit(field.data_type().clone())
        }
    });
    branch.project(Expr::struct_from(values), Arc::clone(output))
}

/// Reconcile before filtering expired transactions and removed domains, as checkpoints do.
pub(super) fn live_actions(
    snapshot: &Snapshot,
    checkpoint: Option<Arc<CheckpointInfo>>,
) -> KernelResult<PlanBuilder> {
    let txn_cutoff = calculate_transaction_expiration_timestamp(snapshot.table_properties())?;
    let actions = ActionSet {
        live_adds: true,
        transactions: true,
        domain_metadata: true,
        ..Default::default()
    };
    MetadataPlanner::new(
        snapshot.log_segment(),
        actions,
        /* use_compactions */ false,
    )
    .with_add_fields(&FILE_FIELDS)
    .with_stats(StatsOptions::none())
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

/// The file statistics of `files` in two branches over the same rows, each projected onto
/// `output` with `constants`: the files by kind and file-size bin, and by kind and deleted-record
/// bin. With `all_files_limit`, the deleted-record branch also collects the added files and
/// removed file keys, capped at one more than the limit.
// TODO: Benchmark against one aggregate by kind and both bins, returned as is (up to 2,328 rows)
// or summed into the bins of each histogram by two more aggregates.
pub(super) fn file_stats_branches(
    files: PlanBuilder,
    size_boundaries: &[i64],
    all_files_limit: Option<usize>,
    output: &SchemaRef,
    constants: &[(&str, Expr)],
) -> KernelResult<[PlanBuilder; 2]> {
    let files = files.project_patch(|patch| append_buckets(patch, size_boundaries))?;
    let sizes = files.clone().aggregate_by(
        [column_name!(KIND), column_name!(SIZE_BUCKET)],
        |aggregate| {
            aggregate
                .aggregate_as(Agg::count_star(), FILES)
                .aggregate_as(Agg::sum(column_name!(fields::SIZE)), BYTES)
        },
    )?;
    let deletion_vectors =
        files.aggregate_by([column_name!(KIND), column_name!(DV_BUCKET)], |aggregate| {
            let aggregate = aggregate
                .aggregate_as(Agg::count_star(), FILES)
                .aggregate_as(Agg::sum(column_name!(DV_CARDINALITY)), DELETED_ROWS);
            let Some(limit) = all_files_limit else {
                return aggregate;
            };
            aggregate
                .aggregate_as(
                    Agg::collect_list(column_name!(ADDED_FILE), cap(limit)),
                    ADDED_FILES,
                )
                .aggregate_as(
                    Agg::collect_list(column_name!(REMOVED_FILE), cap(limit)),
                    REMOVED_FILES,
                )
        })?;
    let branch = |branch, histogram| {
        let constants: Vec<_> = constants
            .iter()
            .cloned()
            .chain([(HISTOGRAM, lit(histogram))])
            .collect();
        onto(branch, output, &constants)
    };
    Ok([
        branch(sizes, histogram::SIZE)?,
        branch(deletion_vectors, histogram::DV)?,
    ])
}

/// The transactions and domains of `rows` in one row of two lists, each capped at one more than
/// its limit. With `versioned`, each entry carries its commit's `version`, so Kernel can keep the
/// newest action per key.
pub(super) fn list_branch(
    rows: PlanBuilder,
    versioned: bool,
    limits: &CrcLimits,
) -> KernelResult<PlanBuilder> {
    let entry = |code: i64, action: &str, entry_type: &StructType| {
        let version = if versioned {
            col!(VERSION)
        } else {
            null_lit(DataType::LONG)
        };
        Expr::case_when(
            [(
                col!(KIND).eq(lit(code)),
                Expr::struct_from([version, Expr::column([action])]),
            )],
            null_lit(DataType::from(entry_type.clone())),
        )
    };
    rows.filter(is_kind(&[kind::TXN, kind::DOMAIN]))?
        .project_patch(|patch| {
            patch
                .append(
                    StructField::nullable(TXN_ENTRY, TXN_ENTRY_TYPE.clone()),
                    entry(kind::TXN, SET_TRANSACTION_NAME, &TXN_ENTRY_TYPE),
                )
                .append(
                    StructField::nullable(DOMAIN_ENTRY, DOMAIN_ENTRY_TYPE.clone()),
                    entry(kind::DOMAIN, DOMAIN_METADATA_NAME, &DOMAIN_ENTRY_TYPE),
                )
        })?
        .aggregate_ungrouped(|aggregate| {
            aggregate
                .aggregate_as(
                    Agg::collect_list(column_name!(TXN_ENTRY), cap(limits.set_transactions)),
                    TXNS,
                )
                .aggregate_as(
                    Agg::collect_list(column_name!(DOMAIN_ENTRY), cap(limits.domain_metadata)),
                    DOMAINS,
                )
        })
}

/// Whether the row's `kind` is one of `kinds`.
pub(super) fn is_kind(kinds: &[i64]) -> Predicate {
    Predicate::or_from(kinds.iter().map(|code| col!(KIND).eq(lit(*code))))
}

pub(super) fn invalid_file() -> KernelError {
    KernelError::ChecksumWriteUnsupported(
        "Cannot resolve a CRC to write: a file action has an invalid size or DV".to_owned(),
    )
}

/// The file-size bin boundaries of `base`'s histogram, or the default ones.
pub(super) fn size_boundaries(base: &Crc) -> Vec<i64> {
    base.file_stats()
        .and_then(|stats| stats.file_size_histogram())
        .map(|histogram| histogram.sorted_bin_boundaries().to_vec())
        .unwrap_or_else(default_size_boundaries)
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
