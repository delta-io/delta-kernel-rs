//! Helpers shared by the CRC plans.

use std::sync::{Arc, LazyLock};

use super::default_size_boundaries;
use crate::action_reconciliation::plan::VERSION;
use crate::actions::{DomainMetadata, SetTransaction, fields};
use crate::crc::{Crc, DeletedRecordCountsHistogram};
use crate::expressions::{Expression as Expr, col, column_name, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::Agg;
use crate::schema::{ArrayType, DataType, SchemaRef, StructField, StructType, ToSchema as _};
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

/// The `kind` codes of the plans' rows.
pub(crate) mod kind {
    pub(crate) const ADD: i64 = 1;
    pub(crate) const REMOVE: i64 = 2;
    pub(crate) const TXN: i64 = 5;
    pub(crate) const DOMAIN: i64 = 6;
}

/// The `histogram` codes of file statistics rows. A row without one is a cell of both histograms.
pub(crate) mod histogram {
    /// A bin of the file-size histogram: `sizeBucket`, `files` and `bytes`.
    pub(crate) const SIZE: i64 = 1;
    /// A bin of the deleted-record histogram: `dvBucket`, `files` and `deletedRows`.
    pub(crate) const DV: i64 = 2;
}

/// The output of every CRC plan. Each branch of a plan fills its own columns and leaves the others
/// NULL, so the branches can be unioned:
///
/// - file statistics: `kind` (add or remove), the buckets, `files`, `bytes` and `deletedRows`, and
///   in `histogram` which histograms the row counts towards (see [`histogram`]);
/// - transactions and domains: `kind`, `version`, `files`, and the `txns` or `domains` list;
/// - commits (incremental only): `kind`, `version`, `operation`, and in `files` the commit's number
///   of file actions.
pub(super) static OUTPUT: LazyLock<SchemaRef> = LazyLock::new(output_schema);

fn output_schema() -> SchemaRef {
    let long = |name: &str| StructField::nullable(name, DataType::LONG);
    let list =
        |name: &str, element: DataType| StructField::nullable(name, ArrayType::new(element, false));
    let fields = vec![
        long(KIND),
        long(SIZE_BUCKET),
        long(DV_BUCKET),
        long(VERSION),
        long(FILES),
        long(BYTES),
        long(DELETED_ROWS),
        long(HISTOGRAM),
        StructField::nullable(fields::OPERATION, DataType::STRING),
        list(TXNS, SetTransaction::to_schema().into()),
        list(DOMAINS, DomainMetadata::to_schema().into()),
    ];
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

/// The file statistics of `files` in two branches over the same rows, each projected onto
/// `output` with `constants`: the files by kind and file-size bin, and by kind and deleted-record
/// bin.
// TODO: Benchmark against one aggregate by kind and both bins, returned as is (up to 2,328 rows)
// or summed into the bins of each histogram by two more aggregates.
pub(super) fn file_stats_branches(
    files: PlanBuilder,
    size_boundaries: &[i64],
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
            aggregate
                .aggregate_as(Agg::count_star(), FILES)
                .aggregate_as(Agg::sum(column_name!(DV_CARDINALITY)), DELETED_ROWS)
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
