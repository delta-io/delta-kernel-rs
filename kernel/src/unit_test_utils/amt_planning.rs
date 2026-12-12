//! Deterministic, metadata-only fixture generator for the classic-vs-AMT planning bench
//! (`kernel/benches/amt_planning.rs`).
//!
//! For every fixture the generator writes an equivalent CLASSIC Delta table and an
//! adaptiveMetadata (AMT) table of a TPC-DS-inspired shape under
//! `$AMT_BENCH_ROOT/<fixture dir>/`, plus a `fixture.json` describing the model: the column list,
//! each query's predicate, and the exact file set Delta data-skipping semantics must select. No
//! data files are written: `Add` actions and content-tree entries point at paths that do not
//! exist, which is enough for the two operations the bench times, snapshot load and
//! `Scan::scan_metadata`.
//!
//! Both tables expose the same logical file set (same relative paths, sizes, row counts, and
//! statistics). The classic table holds every initial file in one commit at version 1, then
//! checkpoints it (with structured stats) and replays the tail commits. The AMT table replaces
//! that commit with a manifest commit at version 1: a root manifest whose `DataManifest` entries
//! reference leaf manifests of `files_per_leaf` files each, carrying per-file and per-leaf
//! aggregate `content_stats`. Tail commits are identical in both tables, except that AMT commits
//! carry the `lastManifestCommit` pointer their readers require. Both tables end with a checksum
//! file at the fixture version.
//!
//! # Entry points
//! - [`generate_amt_planning_fixtures`] (ignored): generates fixtures for the grid named by
//!   `AMT_BENCH_GRID` (`smoke` | `core` | `full`, default `smoke`) into `AMT_BENCH_ROOT` (default
//!   `<workspace>/target/amt-planning`), optionally restricted to fixture directory names
//!   containing `AMT_BENCH_ONLY` (the same semantics the bench applies to the variable). Fixtures
//!   whose `fixture.json` already matches `generator_version` and the requested params are skipped.
//! - [`fixture_formats_agree_with_the_model`]: small-scale end-to-end check that both formats load
//!   at the same version and that data skipping selects exactly the model's files.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ColType::{Double as MONEY, Integer as SK, Long as NUM};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rstest::rstest;
use serde::Serialize;
use serde_json::json;
use url::Url;

use super::cm_field;
use crate::actions::{CheckpointAction, ContentRoot, DomainMetadata, Metadata, Protocol};
#[cfg(feature = "declarative-cdf-in-dev")]
use crate::commit_range::CommitRange;
use crate::content_tree::stats::stats_schema;
use crate::content_tree::test_utils::{
    ColumnStatsValues, added_data_entry, content_stats_value, multi_file_data_manifest_entry,
    write_manifest_with_stats,
};
use crate::content_tree::{ContentTreeNodeEntry, TrackingStatus};
use crate::engine::sync::SyncEngine;
use crate::expressions::{Expression, Predicate as Pred, Scalar};
use crate::row_tracking::RowTrackingDomainMetadata;
use crate::scan::{Scan, StatsOptions};
use crate::schema::{DataType as KernelDataType, SchemaRef, StructType};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{ColumnMappingMode, TableFeature};
use crate::table_properties::{
    CHECKPOINT_WRITE_STATS_AS_STRUCT, COLUMN_MAPPING_MAX_COLUMN_ID, COLUMN_MAPPING_MODE,
    DATA_SKIPPING_NUM_INDEXED_COLS, ENABLE_DELETION_VECTORS, ENABLE_IN_COMMIT_TIMESTAMPS,
    ENABLE_ROW_TRACKING, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
    MATERIALIZED_ROW_ID_COLUMN_NAME,
};
use crate::unit_test_utils::MockProtocolBuilder;
use crate::{Engine, KernelError, KernelResult, Snapshot, Version};

/// Bumps when the generated layout or `fixture.json` contract changes, so stale fixtures
/// regenerate.
const GENERATOR_VERSION: u32 = 4;

/// Version the initial commit (and the classic checkpoint, and the AMT manifest commit) lands at.
const INITIAL_COMMIT_VERSION: u64 = 1;

/// The millisecond timestamp of commit `v`: a fixed base plus the version, so In-Commit
/// Timestamps increase monotonically.
const COMMIT_TIMESTAMP_BASE: i64 = 1_700_000_000_000;

/// The `modificationTime` of every generated data file.
const MODIFICATION_TIME: i64 = 1_700_000_000_000;

/// Files each tail commit adds.
const FILES_PER_TAIL_COMMIT: usize = 3;

/// Directory under the table root holding the AMT root and leaf manifests.
const AMT_METADATA_DIR: &str = "_amt_metadata";

/// The TPC-DS date-key range (`d_date_sk` values) fact shapes draw their date key from.
const DATE_KEY_DOMAIN: (f64, f64) = (2_450_815.0, 2_453_005.0);

/// The `i_item_sk` domain, which stands in for the date key of the `item` shape's queries.
const ITEM_KEY_DOMAIN: (f64, f64) = (1.0, 1_000_000.0);

/// The domain of remaining integer key columns.
const INT_KEY_DOMAIN: (f64, f64) = (1.0, 200_000.0);

/// The domain of long columns.
const LONG_DOMAIN: (f64, f64) = (1.0, 100_000_000.0);

/// The domain of double measure columns.
const DOUBLE_DOMAIN: (f64, f64) = (0.0, 1000.0);

// === Shapes ===

/// The physical type of a generated column.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ColType {
    Integer,
    Long,
    Double,
}

impl ColType {
    /// The Delta logical type name, as `fixture.json` reports it.
    fn name(self) -> &'static str {
        match self {
            ColType::Integer => "integer",
            ColType::Long => "long",
            ColType::Double => "double",
        }
    }
}

/// A TPC-DS-inspired column: its logical name and physical type.
struct ShapeColumn {
    logical: &'static str,
    ty: ColType,
}

/// A generated table shape: an unpartitioned column list plus the columns the queries filter on.
struct Shape {
    id: &'static str,
    columns: &'static [ShapeColumn],
    /// The column `date_range` and `nonselective` window (the date key of fact shapes, the item
    /// key of `item`).
    range_col: usize,
    /// The column `point` filters on equality.
    key_col: usize,
    /// The column `selective_skip` filters with a comparison.
    measure_col: usize,
}

/// Builds a [`ShapeColumn`], for the shape constants below.
const fn col(logical: &'static str, ty: ColType) -> ShapeColumn {
    ShapeColumn { logical, ty }
}

const STORE_SALES: Shape = Shape {
    id: "store_sales",
    columns: &[
        col("ss_sold_date_sk", SK),
        col("ss_sold_time_sk", SK),
        col("ss_item_sk", SK),
        col("ss_customer_sk", SK),
        col("ss_cdemo_sk", SK),
        col("ss_hdemo_sk", SK),
        col("ss_addr_sk", SK),
        col("ss_store_sk", SK),
        col("ss_promo_sk", SK),
        col("ss_ticket_number", NUM),
        col("ss_quantity", SK),
        col("ss_wholesale_cost", MONEY),
        col("ss_list_price", MONEY),
        col("ss_sales_price", MONEY),
        col("ss_ext_discount_amt", MONEY),
        col("ss_ext_sales_price", MONEY),
        col("ss_ext_wholesale_cost", MONEY),
        col("ss_ext_list_price", MONEY),
        col("ss_ext_tax", MONEY),
        col("ss_coupon_amt", MONEY),
        col("ss_net_paid", MONEY),
        col("ss_net_paid_inc_tax", MONEY),
        col("ss_net_profit", MONEY),
    ],
    range_col: 0,
    key_col: 2,
    measure_col: 22,
};

const CATALOG_SALES: Shape = Shape {
    id: "catalog_sales",
    columns: &[
        col("cs_sold_date_sk", SK),
        col("cs_sold_time_sk", SK),
        col("cs_ship_date_sk", SK),
        col("cs_bill_customer_sk", SK),
        col("cs_bill_cdemo_sk", SK),
        col("cs_bill_hdemo_sk", SK),
        col("cs_bill_addr_sk", SK),
        col("cs_ship_customer_sk", SK),
        col("cs_ship_cdemo_sk", SK),
        col("cs_ship_hdemo_sk", SK),
        col("cs_ship_addr_sk", SK),
        col("cs_call_center_sk", SK),
        col("cs_catalog_page_sk", SK),
        col("cs_ship_mode_sk", SK),
        col("cs_warehouse_sk", SK),
        col("cs_item_sk", SK),
        col("cs_promo_sk", SK),
        col("cs_order_number", NUM),
        col("cs_quantity", SK),
        col("cs_wholesale_cost", MONEY),
        col("cs_list_price", MONEY),
        col("cs_sales_price", MONEY),
        col("cs_ext_discount_amt", MONEY),
        col("cs_ext_sales_price", MONEY),
        col("cs_ext_wholesale_cost", MONEY),
        col("cs_ext_list_price", MONEY),
        col("cs_ext_tax", MONEY),
        col("cs_coupon_amt", MONEY),
        col("cs_ext_ship_cost", MONEY),
        col("cs_net_paid", MONEY),
        col("cs_net_paid_inc_tax", MONEY),
        col("cs_net_paid_inc_ship", MONEY),
        col("cs_net_paid_inc_ship_tax", MONEY),
        col("cs_net_profit", MONEY),
    ],
    range_col: 0,
    key_col: 15,
    measure_col: 33,
};

const INVENTORY: Shape = Shape {
    id: "inventory",
    columns: &[
        col("inv_date_sk", SK),
        col("inv_item_sk", SK),
        col("inv_warehouse_sk", SK),
        col("inv_quantity_on_hand", SK),
    ],
    range_col: 0,
    key_col: 1,
    measure_col: 3,
};

/// The numeric columns of TPC-DS `item`; where the real table has string columns this shape
/// substitutes additional numeric placeholders (recorded in each fixture's notes).
const ITEM: Shape = Shape {
    id: "item",
    columns: &[
        col("i_item_sk", SK),
        col("i_class_id", SK),
        col("i_category_id", SK),
        col("i_manufact_id", SK),
        col("i_manager_id", SK),
        col("i_brand_id", SK),
        col("i_color_id", SK),
        col("i_size_id", SK),
        col("i_units", NUM),
        col("i_weight", NUM),
        col("i_current_price", MONEY),
        col("i_wholesale_cost", MONEY),
        col("i_sales_price", MONEY),
        col("i_list_price", MONEY),
        col("i_min_price", MONEY),
        col("i_max_price", MONEY),
        col("i_avg_price", MONEY),
        col("i_coupon_amt", MONEY),
        col("i_net_paid", MONEY),
        col("i_gross_margin", MONEY),
        col("i_discount_pct", MONEY),
        col("i_tax_pct", MONEY),
    ],
    range_col: 0,
    key_col: 0,
    measure_col: 10,
};

fn shape_by_id(id: &str) -> &'static Shape {
    [&STORE_SALES, &CATALOG_SALES, &INVENTORY, &ITEM]
        .into_iter()
        .find(|shape| shape.id == id)
        .unwrap_or_else(|| panic!("unknown shape {id}"))
}

/// The domain `[lo, hi]` a column draws its per-file value range from.
fn column_domain(shape: &Shape, col_index: usize) -> (f64, f64) {
    match col_index {
        i if i == shape.range_col && shape.id == "item" => ITEM_KEY_DOMAIN,
        i if i == shape.range_col => DATE_KEY_DOMAIN,
        _ => match shape.columns[col_index].ty {
            ColType::Integer => INT_KEY_DOMAIN,
            ColType::Long => LONG_DOMAIN,
            ColType::Double => DOUBLE_DOMAIN,
        },
    }
}

// === Parameters and model ===

/// The knobs one fixture is generated with.
#[derive(Clone, Debug, PartialEq, Serialize)]
struct FixtureParams {
    shape: &'static str,
    num_files: usize,
    stat_cols: usize,
    files_per_leaf: usize,
    tail_commits: usize,
    layout: &'static str,
    seed: u64,
}

impl FixtureParams {
    fn shape(&self) -> &'static Shape {
        shape_by_id(self.shape)
    }

    /// The total number of files: the initial commit's files plus the tail commits' files.
    fn total_files(&self) -> usize {
        self.num_files + self.tail_commits * FILES_PER_TAIL_COMMIT
    }

    /// The version of the commit that adds file `file_index`: the initial commit for the first
    /// `num_files` files, then one commit per tail.
    fn commit_version_of(&self, file_index: usize) -> u64 {
        if file_index < self.num_files {
            INITIAL_COMMIT_VERSION
        } else {
            INITIAL_COMMIT_VERSION
                + 1
                + ((file_index - self.num_files) / FILES_PER_TAIL_COMMIT) as u64
        }
    }

    /// The fixture id, whose segments name every knob except the seed.
    fn id(&self) -> String {
        format!(
            "{}/{}/w{}/leaf{}/tail{}/{}",
            self.shape,
            self.num_files,
            self.stat_cols,
            self.files_per_leaf,
            self.tail_commits,
            self.layout
        )
    }
}

/// A generated scalar value: integral types share the `i64` carrier, doubles carry their own.
#[derive(Clone, Debug, PartialEq)]
enum StatValue {
    Integer(i64),
    Long(i64),
    Double(f64),
}

impl StatValue {
    fn to_json(&self) -> serde_json::Value {
        match self {
            StatValue::Integer(v) | StatValue::Long(v) => json!(v),
            StatValue::Double(v) => json!(v),
        }
    }

    /// The kernel scalar of this value, typed as its column.
    fn scalar(&self) -> Scalar {
        match self {
            StatValue::Integer(v) => Scalar::Integer(*v as i32),
            StatValue::Long(v) => Scalar::Long(*v),
            StatValue::Double(v) => Scalar::Double(*v),
        }
    }

    fn as_f64(&self) -> f64 {
        match self {
            StatValue::Integer(v) | StatValue::Long(v) => *v as f64,
            StatValue::Double(v) => *v,
        }
    }

    /// The value of column type `ty` at `v`, rounding integral types onto their grid.
    fn of(ty: ColType, v: f64) -> Self {
        match ty {
            ColType::Integer => StatValue::Integer(v.round() as i64),
            ColType::Long => StatValue::Long(v.round() as i64),
            ColType::Double => StatValue::Double(v),
        }
    }

    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (StatValue::Double(a), StatValue::Double(b)) => a.total_cmp(b),
            (a, b) => a.as_f64().total_cmp(&b.as_f64()),
        }
    }
}

/// A column statistic of one file: the inclusive non-null value range and the null count.
#[derive(Clone, Debug)]
struct ColStat {
    min: StatValue,
    max: StatValue,
    null_count: i64,
}

impl ColStat {
    /// Whether the file's `[min, max]` range admits a value satisfying `column OP value`, per the
    /// data-skipping semantics of [`crate::kernel_predicates`]: `lt`/`le` consult the minimum,
    /// `gt`/`ge` the maximum, and `eq` requires the bounds to bracket the value.
    fn cmp_bound(&self, value: &StatValue, op: &str) -> bool {
        match op {
            "eq" => {
                self.min.cmp(value) != Ordering::Greater && self.max.cmp(value) != Ordering::Less
            }
            "lt" => self.min.cmp(value) == Ordering::Less,
            "le" => self.min.cmp(value) != Ordering::Greater,
            "gt" => self.max.cmp(value) == Ordering::Greater,
            "ge" => self.max.cmp(value) != Ordering::Less,
            other => panic!("unknown op {other}"),
        }
    }
}

/// One generated file: its path, size, row count, row-tracking numbers, and statistics for the
/// first `stat_cols` columns.
#[derive(Clone, Debug)]
struct FileModel {
    path: String,
    size: i64,
    num_records: i64,
    first_row_id: i64,
    commit_version: u64,
    stats: Vec<ColStat>,
}

/// A query predicate term over one column: `column op value`, or the inclusive range
/// `lo <= column <= hi`.
#[derive(Clone)]
enum Term {
    Compare {
        col: usize,
        op: &'static str,
        value: StatValue,
    },
    Between {
        col: usize,
        lo: StatValue,
        hi: StatValue,
    },
}

impl Term {
    /// The predicate term as the `fixture.json` representation the bench converts back into a
    /// kernel predicate.
    fn to_json(&self, shape: &Shape) -> serde_json::Value {
        match self {
            Term::Compare { col, op, value } => json!({
                "column": shape.columns[*col].logical,
                "op": op,
                "value": value.to_json(),
            }),
            Term::Between { col, lo, hi } => json!({
                "column": shape.columns[*col].logical,
                "op": "between",
                "lo": lo.to_json(),
                "hi": hi.to_json(),
            }),
        }
    }

    /// Whether a file's statistics prove the term can hold. A column without statistics never
    /// prunes, matching kernel: unindexed columns fold to NULL, which keeps the file. Every file
    /// carries statistics for exactly the first `stat_cols` columns, so an index past them finds
    /// none.
    fn keeps(&self, file: &FileModel) -> bool {
        let column_index = match self {
            Term::Compare { col, .. } | Term::Between { col, .. } => *col,
        };
        // `FileModel.stats` holds exactly the first `stat_cols` columns, so an index past it has
        // no statistics and never prunes.
        let Some(stat) = file.stats.get(column_index) else {
            return true;
        };
        match self {
            Term::Compare { op, value, .. } => stat.cmp_bound(value, op),
            Term::Between { lo, hi, .. } => {
                // Inclusive window: keep when the file's range intersects [lo, hi].
                stat.min.cmp(hi) != Ordering::Greater && stat.max.cmp(lo) != Ordering::Less
            }
        }
    }
}

/// A generated query: its name, predicate terms, and the files data skipping must select.
struct ModelQuery {
    name: &'static str,
    terms: Vec<Term>,
    expected_paths: Vec<String>,
}

/// The deterministic model one fixture is generated from.
struct Model {
    params: FixtureParams,
    shape: &'static Shape,
    /// Every file in commit order: the initial commit's files first, then each tail commit's.
    files: Vec<FileModel>,
    queries: Vec<ModelQuery>,
}

/// The base multiplier scattering a file's non-date column bands over their domains; prime and
/// larger than any grid size. Each column multiplies it by its own odd index, so clustered
/// columns' bands are decorrelated from one another.
const SCATTER_MULTIPLIER: u64 = 2_654_435_761;

/// The per-column scatter offset added to the scrambled file index.
const SCATTER_OFFSET_MULTIPLIER: u64 = 0x9E37_79B9_7F4A_7C15;

/// The scattered band position of file `file_index` for column `col_index`: the file index
/// scrambled by a per-column multiplier and offset, mod the band count.
fn scatter_position(file_index: usize, num_files: usize, col_index: usize) -> u64 {
    let multiplier = SCATTER_MULTIPLIER.wrapping_mul(col_index as u64 | 1);
    let offset = (col_index as u64).wrapping_mul(SCATTER_OFFSET_MULTIPLIER);
    ((file_index as u64)
        .wrapping_mul(multiplier)
        .wrapping_add(offset))
        % num_files.max(1) as u64
}

/// Where in its domain a column's per-file band sits.
#[derive(Clone, Copy)]
enum BandLayout {
    /// At the file's own position: the date column, so files, and the leaves grouping them in
    /// order, hold consecutive date ranges.
    Contiguous,
    /// At a per-column scattered position, so clustered columns' ranges are decorrelated.
    Scattered,
    /// A wide band drawn anywhere in the domain.
    Random,
}

/// Builds the model: per-file statistics for every stats-bearing column, then the query
/// definitions and their expected file sets.
fn build_model(params: FixtureParams) -> Model {
    let shape = params.shape();
    assert!(
        params.stat_cols <= shape.columns.len(),
        "stat_cols {} exceeds the width of shape {}",
        params.stat_cols,
        shape.id
    );
    let mut rng = StdRng::seed_from_u64(params.seed);
    let clustered = params.layout == "clustered";

    // Row width drives the synthetic file sizes: 8 bytes per column plus per-row overhead.
    let bytes_per_row = 8 * shape.columns.len() as i64 + 40;
    let mut files = Vec::with_capacity(params.total_files());
    let mut next_row_id = 0i64;
    for file_index in 0..params.total_files() {
        let num_records = 10_000 + rng.random_range(0..90_000i64);
        let stats = (0..params.stat_cols)
            .map(|col_index| {
                let column = &shape.columns[col_index];
                let layout = if !clustered {
                    BandLayout::Random
                } else if col_index == shape.range_col {
                    BandLayout::Contiguous
                } else {
                    BandLayout::Scattered
                };
                let (min, max) = value_band(
                    column.ty,
                    column_domain(shape, col_index),
                    file_index,
                    params.num_files,
                    col_index,
                    layout,
                    &mut rng,
                );
                ColStat {
                    min,
                    max,
                    // Only double measures carry nulls; a file with every value null would have
                    // no bounds, which the model and the aggregates do not cover.
                    null_count: if column.ty == ColType::Double {
                        num_records / 100
                    } else {
                        0
                    },
                }
            })
            .collect();
        files.push(FileModel {
            path: format!("part-{file_index:08}.parquet"),
            size: num_records * bytes_per_row + rng.random_range(0..50_000i64),
            num_records,
            first_row_id: next_row_id,
            commit_version: params.commit_version_of(file_index),
            stats,
        });
        next_row_id += num_records;
    }

    let queries = build_queries(shape, &files);
    Model {
        params,
        shape,
        files,
        queries,
    }
}

/// The inclusive value band file `file_index` holds for a column of `ty` over domain `[lo, hi]`.
///
/// Clustered bands tile the domain in `span / num_files` slices: the contiguous layout (the date
/// column) takes the slice at the file's own position, so files, and the leaves grouping them in
/// order, hold consecutive monotonically increasing ranges, and tail files clamp onto the last
/// slice; the scattered layout takes the slice at the column's scrambled position. Consecutive
/// files may share a value when there are more files than domain values. The random layout draws
/// a band covering a tenth of the domain anywhere. Every layout then jitters the band edges
/// inward, so per-file bounds do not all sit exactly on band edges.
fn value_band(
    ty: ColType,
    (lo, hi): (f64, f64),
    file_index: usize,
    num_files: usize,
    col_index: usize,
    layout: BandLayout,
    rng: &mut StdRng,
) -> (StatValue, StatValue) {
    let span = hi - lo;
    let (band_lo, band_hi) = if span <= 0.0 {
        (lo, hi)
    } else {
        let (start, width) = match layout {
            BandLayout::Contiguous => {
                let width = span / num_files as f64;
                let position = file_index.min(num_files - 1);
                (lo + span * position as f64 / num_files as f64, width)
            }
            BandLayout::Scattered => {
                let width = span / num_files as f64;
                let position = scatter_position(file_index, num_files, col_index);
                (lo + span * position as f64 / num_files as f64, width)
            }
            BandLayout::Random => {
                let width = (span / 10.0).max(1.0);
                (lo + rng.random_range(0.0..=(span - width).max(0.0)), width)
            }
        };
        let (band_lo, band_hi) = (start, (start + width).min(hi));
        // Jitter the band edges inward, so per-file bounds do not all sit exactly on band edges.
        let jitter = |rng: &mut StdRng| {
            let slack = (band_hi - band_lo) / 4.0;
            if slack > 0.0 {
                rng.random_range(0.0..=slack)
            } else {
                0.0
            }
        };
        let min = band_lo + jitter(rng);
        let max = band_hi - jitter(rng);
        (min.min(max), max.max(min))
    };
    (StatValue::of(ty, band_lo), StatValue::of(ty, band_hi))
}

// === Queries ===

/// The files a predicate of `terms` selects, as indices into `files`.
fn selected_files<'a>(
    files: &'a [FileModel],
    terms: &'a [Term],
) -> impl Iterator<Item = usize> + use<'a> {
    files
        .iter()
        .enumerate()
        .filter(move |(_, file)| terms.iter().all(|term| term.keeps(file)))
        .map(|(index, _)| index)
}

/// The equality value for `point` and `selective_skip`: the midpoint of the middle file's key
/// range. That file's own statistics admit its midpoint (rounding a midpoint of integral bounds
/// stays within them), so the selected set is never empty. When the key column has no statistics,
/// no value prunes and the domain midpoint stands in.
fn point_value(shape: &Shape, files: &[FileModel]) -> StatValue {
    let ty = shape.columns[shape.key_col].ty;
    let (lo, hi) = column_domain(shape, shape.key_col);
    let Some(stat) = files[files.len() / 2].stats.get(shape.key_col) else {
        return StatValue::of(ty, (lo + hi) / 2.0);
    };
    let value = StatValue::of(ty, (stat.min.as_f64() + stat.max.as_f64()) / 2.0);
    let key_term = Term::Compare {
        col: shape.key_col,
        op: "eq",
        value: value.clone(),
    };
    assert!(
        selected_files(files, &[key_term]).next().is_some(),
        "the middle file's key midpoint must select at least that file"
    );
    value
}

/// The `measure > x` threshold for `selective_skip`: the highest gap between consecutive
/// key-matched file maxima that fits a threshold clearing both maxima, walked from the top. The
/// measure term then prunes every key-matched file but the one(s) with the highest maximum, so
/// `selective_skip` is at least as selective as `point`. The clearance matters because the
/// threshold travels through `fixture.json` as a JSON number, which serde_json parses only
/// within 1 ulp: a threshold sitting exactly on a key file's maximum can parse below it, and
/// kernel (comparing the parsed literal against the exactly stored maximum) then keeps a file
/// the model's exact comparison prunes. When the measure column has no statistics the term
/// cannot prune and the domain top stands in.
fn measure_threshold(shape: &Shape, files: &[FileModel], key_value: &StatValue) -> StatValue {
    let ty = shape.columns[shape.measure_col].ty;
    let (_, hi) = column_domain(shape, shape.measure_col);
    let Some(_) = files[0].stats.get(shape.measure_col) else {
        return StatValue::of(ty, hi);
    };
    let key_term = Term::Compare {
        col: shape.key_col,
        op: "eq",
        value: key_value.clone(),
    };
    let mut key_maxima: Vec<f64> = selected_files(files, std::slice::from_ref(&key_term))
        .map(|index| files[index].stats[shape.measure_col].max.as_f64())
        .collect();
    key_maxima.sort_by(|a, b| b.total_cmp(a));
    key_maxima.dedup();
    for pair in key_maxima.windows(2) {
        let Some(candidate) = clear_threshold(pair[0], pair[1]) else {
            continue;
        };
        let threshold = StatValue::of(ty, candidate);
        // `StatValue::of` rounds onto the column's grid, which can land the threshold back on
        // the top maximum and prune every key file; skip gaps whose rounded threshold does not
        // keep at least one key-matched file.
        if key_maxima
            .iter()
            .any(|key_max| *key_max > threshold.as_f64())
        {
            return threshold;
        }
    }
    // No gap leaves the clearance: drop just below the lowest key maximum, which keeps every
    // key-matched file (selective_skip then selects the same files as point).
    let lowest = key_maxima
        .iter()
        .copied()
        .min_by(|a, b| a.total_cmp(b))
        .expect("key files exist");
    StatValue::of(ty, lowest - 1.0)
}

/// A value strictly between `next` and `top`, at least two ulps away from each, or `None` when
/// the gap is too tight for that clearance.
fn clear_threshold(top: f64, next: f64) -> Option<f64> {
    let mid = next + (top - next) / 2.0;
    // Rounding can collapse the midpoint onto an edge when the gap is 1-2 ulps wide.
    if mid <= next || mid >= top {
        return None;
    }
    let ulp = mid.next_up() - mid;
    (mid - next >= 2.0 * ulp && top - mid >= 2.0 * ulp).then_some(mid)
}

/// Builds the five queries of a shape, deriving their predicates and expected file sets from the
/// generated statistics.
fn build_queries(shape: &Shape, files: &[FileModel]) -> Vec<ModelQuery> {
    let range_ty = shape.columns[shape.range_col].ty;
    let (range_lo_domain, range_hi_domain) = column_domain(shape, shape.range_col);
    let range_span = range_hi_domain - range_lo_domain;
    // A 30-day window over the TPC-DS date-key domain, scaled proportionally for wider domains
    // such as `item`'s key.
    let window_width = (range_span * 30.0 / 2190.0).max(30.0);
    let window_lo = range_lo_domain + range_span / 3.0;

    let key_value = point_value(shape, files);
    let measure_threshold = measure_threshold(shape, files, &key_value);

    let definitions: [(&'static str, Vec<Term>); 5] = [
        ("full", vec![]),
        (
            "date_range",
            vec![Term::Between {
                col: shape.range_col,
                lo: StatValue::of(range_ty, window_lo),
                hi: StatValue::of(range_ty, (window_lo + window_width).min(range_hi_domain)),
            }],
        ),
        (
            "selective_skip",
            vec![
                Term::Compare {
                    col: shape.key_col,
                    op: "eq",
                    value: key_value.clone(),
                },
                Term::Compare {
                    col: shape.measure_col,
                    op: "gt",
                    value: measure_threshold,
                },
            ],
        ),
        (
            "point",
            vec![Term::Compare {
                col: shape.key_col,
                op: "eq",
                value: key_value.clone(),
            }],
        ),
        (
            "nonselective",
            vec![Term::Between {
                col: shape.range_col,
                lo: StatValue::of(range_ty, range_lo_domain + range_span * 0.05),
                hi: StatValue::of(range_ty, range_lo_domain + range_span * 0.95),
            }],
        ),
    ];

    definitions
        .into_iter()
        .map(|(name, terms)| {
            let expected_paths = selected_files(files, &terms)
                .map(|index| files[index].path.clone())
                .collect();
            ModelQuery {
                name,
                terms,
                expected_paths,
            }
        })
        .collect()
}

// === Table protocol and metadata ===

/// The protocol and metadata both tables of a fixture share (minus `adaptiveMetadata-preview` on
/// the classic table).
struct TableSpec {
    /// The logical schema mapped to physical names and Parquet field IDs, which the AMT
    /// `content_stats` schema is built from.
    physical: StructType,
    protocol: Protocol,
    metadata: Metadata,
}

/// The physical name of the column at `column_index`, deterministic and identical across both
/// tables of a fixture.
fn physical_name(column_index: usize) -> String {
    format!("col-{column_index:04}")
}

/// Builds the protocol and metadata of one fixture's table, validating them as a table
/// configuration. `adaptive` adds the `adaptiveMetadata-preview` feature.
fn table_spec(
    params: &FixtureParams,
    table_root: &Url,
    adaptive: bool,
) -> crate::Result<TableSpec> {
    let shape = params.shape();
    let fields = shape.columns.iter().enumerate().map(|(index, column)| {
        cm_field(
            column.logical,
            (index + 1) as i64,
            &physical_name(index),
            column_type(column.ty),
        )
    });
    let schema = Arc::new(StructType::try_new(fields)?);
    let physical = schema.make_physical(ColumnMappingMode::Id)?;

    let mut features = vec![
        TableFeature::ColumnMapping,
        TableFeature::DeletionVectors,
        TableFeature::RowTracking,
        TableFeature::DomainMetadata,
        TableFeature::InCommitTimestamp,
    ];
    if adaptive {
        features.insert(0, TableFeature::AdaptiveMetadataPreview);
    }
    let protocol = MockProtocolBuilder::new().with_features(features).build();

    // The table id derives from the params so regeneration is byte-deterministic.
    let mut rng = StdRng::seed_from_u64(params.seed ^ 0x616d_745f_6265_6e63);
    let mut bytes = [0u8; 16];
    rng.fill(&mut bytes[..]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let table_id = uuid::Uuid::from_bytes(bytes).to_string();
    let properties = HashMap::from([
        (COLUMN_MAPPING_MODE.to_string(), "id".to_string()),
        (
            COLUMN_MAPPING_MAX_COLUMN_ID.to_string(),
            shape.columns.len().to_string(),
        ),
        (ENABLE_ROW_TRACKING.to_string(), "true".to_string()),
        (
            MATERIALIZED_ROW_ID_COLUMN_NAME.to_string(),
            format!("_row-id-col-{table_id}"),
        ),
        (
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME.to_string(),
            format!("_row-commit-version-col-{table_id}"),
        ),
        (ENABLE_DELETION_VECTORS.to_string(), "true".to_string()),
        (ENABLE_IN_COMMIT_TIMESTAMPS.to_string(), "true".to_string()),
        (
            CHECKPOINT_WRITE_STATS_AS_STRUCT.to_string(),
            "true".to_string(),
        ),
        (
            DATA_SKIPPING_NUM_INDEXED_COLS.to_string(),
            params.stat_cols.to_string(),
        ),
    ]);
    let metadata = Metadata::from_parts(
        table_id,
        None,
        None,
        "parquet".into(),
        HashMap::new(),
        serde_json::to_string(schema.as_ref())
            .map_err(|e| KernelError::generic(format!("failed to serialize schema: {e}")))?,
        vec![],
        Some(COMMIT_TIMESTAMP_BASE),
        properties,
    );
    // Validate the configuration the way a reader would, before anything is written.
    TableConfiguration::try_new(metadata.clone(), protocol.clone(), table_root.clone(), 0)?;
    Ok(TableSpec {
        physical,
        protocol,
        metadata,
    })
}

/// The kernel type of a generated column.
fn column_type(ty: ColType) -> KernelDataType {
    match ty {
        ColType::Integer => KernelDataType::INTEGER,
        ColType::Long => KernelDataType::LONG,
        ColType::Double => KernelDataType::DOUBLE,
    }
}

/// The `commitInfo` line every commit carries: a fixed-base In-Commit Timestamp, a blind-append
/// `WRITE` operation (which checksum replay classifies as incremental-safe), the commit-level
/// `dataChange` the AMT RFC requires, and, for AMT tables from the manifest commit on, the
/// `lastManifestCommit` pointer naming the manifest commit.
fn commit_info_line(version: u64, with_pointer: bool) -> String {
    let timestamp = COMMIT_TIMESTAMP_BASE + version as i64;
    let mut info = json!({
        "timestamp": timestamp,
        "inCommitTimestamp": timestamp,
        "operation": "WRITE",
        "isBlindAppend": true,
        "dataChange": true,
    });
    if with_pointer {
        info["lastManifestCommit"] = json!({
            "version": INITIAL_COMMIT_VERSION,
            "contentRootVersion": INITIAL_COMMIT_VERSION,
        });
    }
    json!({ "commitInfo": info }).to_string()
}

/// The `add` action line for `file`: path, size, row-tracking numbers, and the JSON statistics of
/// the first `stat_cols` columns keyed by physical name, flagged both `tightBounds` and the
/// `tightStats` the AMT RFC requires.
fn add_action_line(file: &FileModel) -> String {
    let mut min_values = serde_json::Map::new();
    let mut max_values = serde_json::Map::new();
    let mut null_counts = serde_json::Map::new();
    for (index, stat) in file.stats.iter().enumerate() {
        let name = physical_name(index);
        min_values.insert(name.clone(), stat.min.to_json());
        max_values.insert(name.clone(), stat.max.to_json());
        null_counts.insert(name, json!(stat.null_count));
    }
    let stats = json!({
        "numRecords": file.num_records,
        "minValues": min_values,
        "maxValues": max_values,
        "nullCount": null_counts,
        "tightBounds": true,
        "tightStats": true,
    })
    .to_string();
    json!({ "add": {
        "path": file.path,
        "partitionValues": {},
        "size": file.size,
        "modificationTime": MODIFICATION_TIME,
        "dataChange": true,
        "stats": stats,
        "baseRowId": file.first_row_id,
        "defaultRowCommitVersion": file.commit_version,
    } })
    .to_string()
}

// === Commit file writing ===

/// Writes `lines` (one JSON action per line) as the commit at `version` under `dir/_delta_log`.
fn write_commit_file(dir: &Path, version: u64, lines: &[String]) -> KernelResult<()> {
    let path = dir.join("_delta_log").join(format!("{version:020}.json"));
    fs::write(&path, lines.join("\n") + "\n")
        .map_err(|e| KernelError::generic(format!("failed to write {}: {e}", path.display())))
}

/// Streams `files` as `add` actions into the commit at `version`, one JSON line per file, so
/// fixtures with many files do not build the whole commit in memory. The commitInfo line
/// (`with_pointer` as in [`commit_info_line`]) and the row-tracking high-water mark after `files`
/// come first.
fn write_add_commit_file(
    dir: &Path,
    version: u64,
    files: &[FileModel],
    with_pointer: bool,
) -> KernelResult<()> {
    let path = dir.join("_delta_log").join(format!("{version:020}.json"));
    let file = fs::File::create(&path)
        .map_err(|e| KernelError::generic(format!("failed to create {}: {e}", path.display())))?;
    let mut writer = std::io::BufWriter::with_capacity(1 << 20, file);
    writeln!(writer, "{}", commit_info_line(version, with_pointer))
        .map_err(|e| KernelError::generic(format!("failed to write commitInfo: {e}")))?;
    let domain = json!({ "domainMetadata": row_tracking_domain(files)? });
    writeln!(writer, "{domain}")
        .map_err(|e| KernelError::generic(format!("failed to write domainMetadata: {e}")))?;
    for file in files {
        writeln!(writer, "{}", add_action_line(file))
            .map_err(|e| KernelError::generic(format!("failed to write add action: {e}")))?;
    }
    writer
        .flush()
        .map_err(|e| KernelError::generic(format!("failed to flush commit: {e}")))
}

/// The `delta.rowTracking` domain metadata after a commit adding `files`: the high-water mark is
/// the last row ID they assign, since row IDs are assigned sequentially in commit order.
fn row_tracking_domain(files: &[FileModel]) -> KernelResult<DomainMetadata> {
    let last = files
        .last()
        .ok_or_else(|| KernelError::generic("a commit adding no files assigns no row IDs"))?;
    DomainMetadata::try_from(RowTrackingDomainMetadata::new(
        last.first_row_id + last.num_records - 1,
    ))
}

/// The `protocol` and `metaData` action lines of `spec`, shared by every table of a fixture.
fn protocol_metadata_lines(spec: &TableSpec) -> (String, String) {
    (
        json!({ "protocol": &spec.protocol }).to_string(),
        json!({ "metaData": &spec.metadata }).to_string(),
    )
}

// === Classic table ===

/// Writes the classic table of a fixture into `dir` and returns the elapsed time and disk usage.
///
/// Version 0 holds the protocol and metadata, version 1 the initial commit (checkpointed by
/// kernel with structured stats afterwards), and versions 2.. the tail commits. A checksum file
/// ends the log at the fixture version.
fn write_classic_table(
    dir: &Path,
    model: &Model,
    spec: &TableSpec,
    table_root: &Url,
) -> crate::Result<(Duration, u64)> {
    let start = Instant::now();
    let engine = SyncEngine::new();

    let (protocol_line, metadata_line) = protocol_metadata_lines(spec);
    write_commit_file(
        dir,
        0,
        &[commit_info_line(0, false), protocol_line, metadata_line],
    )?;
    write_add_commit_file(
        dir,
        INITIAL_COMMIT_VERSION,
        &model.files[..model.params.num_files],
        false,
    )?;

    // The fully synchronous engine blocks on its own I/O, so the checkpoint runs on this thread;
    // the tests calling this must not enter a tokio runtime context (see the module tests).
    let snapshot = Snapshot::builder_for(table_root.as_str()).build(&engine)?;
    snapshot.checkpoint(&engine, None)?;

    for tail in 0..model.params.tail_commits {
        let version = INITIAL_COMMIT_VERSION + 1 + tail as u64;
        let start = model.params.num_files + tail * FILES_PER_TAIL_COMMIT;
        write_add_commit_file(
            dir,
            version,
            &model.files[start..start + FILES_PER_TAIL_COMMIT],
            false,
        )?;
    }

    let snapshot = Snapshot::builder_for(table_root.as_str()).build(&engine)?;
    snapshot.write_checksum(&engine)?;
    Ok((start.elapsed(), directory_size(dir)))
}

// === AMT table ===

/// Writes the AMT table of a fixture into `dir` and returns the elapsed time and disk usage.
///
/// Version 0 holds the protocol and metadata; version 1 is the manifest commit, whose root
/// manifest references one leaf manifest per `files_per_leaf` files (per-file `content_stats` on
/// the leaf entries, per-leaf aggregates on the root entries); versions 2.. replay the tail
/// commits. A checksum file ends the log at the fixture version.
fn write_amt_table(
    dir: &Path,
    model: &Model,
    spec: &TableSpec,
    table_root: &Url,
) -> crate::Result<(Duration, u64)> {
    let start = Instant::now();
    let engine = SyncEngine::new();
    let params = &model.params;

    let (protocol_line, metadata_line) = protocol_metadata_lines(spec);
    write_commit_file(
        dir,
        0,
        &[
            commit_info_line(0, false),
            protocol_line.clone(),
            metadata_line.clone(),
        ],
    )?;

    // The `content_stats` schema covers the columns statistics are generated for; leaves and the
    // root manifest share it so per-file and aggregate values line up field for field.
    let stats_bearing =
        StructType::new_unchecked(spec.physical.fields().take(params.stat_cols).cloned());
    let content_stats_schema = stats_schema(&stats_bearing)?;

    fs::create_dir_all(dir.join(AMT_METADATA_DIR))
        .map_err(|e| KernelError::generic(format!("failed to create manifest dir: {e}")))?;
    let mut root_entries: Vec<ContentTreeNodeEntry> = Vec::new();
    let mut root_stats: Vec<Scalar> = Vec::new();
    for (leaf_index, leaf_files) in model.files[..params.num_files]
        .chunks(params.files_per_leaf)
        .enumerate()
    {
        let leaf_path = format!("{AMT_METADATA_DIR}/leaf-{leaf_index:06}.parquet");
        let entries: Vec<ContentTreeNodeEntry> = leaf_files
            .iter()
            .map(|file| {
                // ADDED leaf entries leave every row-tracking field null, inheriting from the
                // root DataManifest entry: the read path assigns firstRowId sequentially from the
                // parent's, which matches the model's row-ID assignment, and takes
                // defaultRowCommitVersion from the parent's sequence number.
                let mut entry = added_data_entry(&file.path, file.size, file.num_records, 0, 0);
                entry.tracking.snapshot_id = None;
                entry.tracking.sequence_number = None;
                entry.tracking.file_sequence_number = None;
                entry.tracking.first_row_id = None;
                entry.tight_stats = Some(true);
                entry
            })
            .collect();
        let per_file_stats: Vec<Scalar> = leaf_files
            .iter()
            .map(|file| file_content_stats(file, &content_stats_schema))
            .collect::<KernelResult<_>>()?;
        let leaf_file = write_manifest_with_stats(
            &engine,
            table_root.join(&leaf_path).map_err(KernelError::from)?,
            &entries,
            &content_stats_schema,
            per_file_stats,
        );
        // The root entry's stats aggregate the leaf's files, so leaf-level skipping bounds every
        // row the leaf holds: min of mins, max of maxes, summed counts. Aggregating tight per-file
        // stats keeps the aggregate tight.
        let aggregate = aggregate_column_stats(leaf_files);
        root_stats.push(content_stats_value(&content_stats_schema, &aggregate)?);
        let mut root_entry = multi_file_data_manifest_entry(
            &leaf_path,
            leaf_file.size as i64,
            TrackingStatus::Added,
            leaf_files.len() as i32,
            leaf_files.iter().map(|f| f.num_records).sum::<i64>(),
            leaf_files[0].first_row_id,
            INITIAL_COMMIT_VERSION as i64,
        );
        root_entry.tight_stats = Some(true);
        root_entries.push(root_entry);
    }
    let root_path = format!("{AMT_METADATA_DIR}/root.parquet");
    let root_file = write_manifest_with_stats(
        &engine,
        table_root.join(&root_path).map_err(KernelError::from)?,
        &root_entries,
        &content_stats_schema,
        root_stats,
    );

    // The AMT RFC requires system domains inside the checkpoint action, and a top-level action in
    // the commit that changes them.
    let row_tracking = row_tracking_domain(&model.files[..params.num_files])?;
    let row_tracking_line = json!({ "domainMetadata": &row_tracking }).to_string();
    let checkpoint = CheckpointAction::new(
        INITIAL_COMMIT_VERSION as i64,
        ContentRoot::new(
            root_path,
            root_file.size as i64,
            INITIAL_COMMIT_VERSION as i64,
        ),
        spec.protocol.clone(),
        spec.metadata.clone(),
        vec![],
        vec![row_tracking],
    );
    write_commit_file(
        dir,
        INITIAL_COMMIT_VERSION,
        &[
            commit_info_line(INITIAL_COMMIT_VERSION, true),
            protocol_line,
            metadata_line,
            row_tracking_line,
            json!({ "checkpoint": &checkpoint }).to_string(),
        ],
    )?;

    for tail in 0..params.tail_commits {
        let version = INITIAL_COMMIT_VERSION + 1 + tail as u64;
        let start = params.num_files + tail * FILES_PER_TAIL_COMMIT;
        write_add_commit_file(
            dir,
            version,
            &model.files[start..start + FILES_PER_TAIL_COMMIT],
            true,
        )?;
    }

    let snapshot = Snapshot::builder_for(table_root.as_str()).build(&engine)?;
    snapshot.write_checksum(&engine)?;
    Ok((start.elapsed(), directory_size(dir)))
}

/// The `content_stats` value of one data file entry, over the stats-bearing columns.
fn file_content_stats(file: &FileModel, schema: &StructType) -> KernelResult<Scalar> {
    let columns = file
        .stats
        .iter()
        .map(|stat| ColumnStatsValues {
            lower_bound: Some(stat.min.scalar()),
            upper_bound: Some(stat.max.scalar()),
            value_count: file.num_records,
            null_value_count: stat.null_count,
            nan_value_count: 0,
        })
        .collect::<Vec<_>>();
    content_stats_value(schema, &columns)
}

/// The per-column aggregate `content_stats` of a leaf's files: min of mins, max of maxes, and
/// sums of the value, null, and NaN counts.
fn aggregate_column_stats(files: &[FileModel]) -> Vec<ColumnStatsValues> {
    let stat_cols = files[0].stats.len();
    (0..stat_cols)
        .map(|column_index| {
            let mut min = files[0].stats[column_index].min.clone();
            let mut max = files[0].stats[column_index].max.clone();
            let mut value_count = 0i64;
            let mut null_value_count = 0i64;
            for file in files {
                let stat = &file.stats[column_index];
                if stat.min.cmp(&min) == Ordering::Less {
                    min = stat.min.clone();
                }
                if stat.max.cmp(&max) == Ordering::Greater {
                    max = stat.max.clone();
                }
                value_count += file.num_records;
                null_value_count += stat.null_count;
            }
            ColumnStatsValues {
                lower_bound: Some(min.scalar()),
                upper_bound: Some(max.scalar()),
                value_count,
                null_value_count,
                // No generated value is NaN, so the aggregate stays zero.
                nan_value_count: 0,
            }
        })
        .collect()
}

/// The total size in bytes of every file under `dir`.
fn directory_size(dir: &Path) -> u64 {
    walkdir::WalkDir::new(dir)
        .into_iter()
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| entry.metadata().ok())
        .filter(|metadata| metadata.is_file())
        .map(|metadata| metadata.len())
        .sum()
}

// === fixture.json ===

/// One column of `fixture.json`'s column list.
#[derive(Serialize)]
struct ColumnJson {
    logical: String,
    physical: String,
    #[serde(rename = "type")]
    column_type: &'static str,
    has_stats: bool,
}

/// One query of `fixture.json`: the predicate terms and the file set data skipping must select.
#[derive(Serialize)]
struct QueryJson {
    name: &'static str,
    predicate: Vec<serde_json::Value>,
    expected_paths: Vec<String>,
}

#[derive(Serialize)]
struct GenerationMs {
    classic: u128,
    amt: u128,
}

#[derive(Serialize)]
struct DiskBytes {
    classic: u64,
    amt: u64,
}

/// The `fixture.json` contract the bench reads.
#[derive(Serialize)]
struct FixtureJson<'a> {
    generator_version: u32,
    id: String,
    params: &'a FixtureParams,
    classic_path: &'static str,
    amt_path: &'static str,
    version: u64,
    columns: Vec<ColumnJson>,
    queries: Vec<QueryJson>,
    notes: Vec<String>,
    generation_ms: GenerationMs,
    disk_bytes: DiskBytes,
}

/// Writes `fixture.json` for a generated fixture.
fn write_fixture_json(
    dir: &Path,
    model: &Model,
    classic: (Duration, u64),
    amt: (Duration, u64),
) -> KernelResult<()> {
    let params = &model.params;
    let columns = model
        .shape
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| ColumnJson {
            logical: column.logical.to_string(),
            physical: physical_name(index),
            column_type: column.ty.name(),
            has_stats: index < params.stat_cols,
        })
        .collect();
    let queries = model
        .queries
        .iter()
        .map(|query| {
            let mut expected_paths = query.expected_paths.clone();
            expected_paths.sort();
            QueryJson {
                name: query.name,
                predicate: query.terms.iter().map(|t| t.to_json(model.shape)).collect(),
                expected_paths,
            }
        })
        .collect();
    let fixture = FixtureJson {
        generator_version: GENERATOR_VERSION,
        id: params.id(),
        params,
        classic_path: "classic/",
        amt_path: "amt/",
        version: INITIAL_COMMIT_VERSION + params.tail_commits as u64,
        columns,
        queries,
        notes: vec![
            "Metadata-only tables: add paths and AMT entry locations name files that do not \
             exist."
                .to_string(),
            "Both tables share the protocol features columnMapping (id mode), deletionVectors, \
             rowTracking, domainMetadata, and inCommitTimestamp; the AMT table additionally \
             enables adaptiveMetadata-preview."
                .to_string(),
            "Tail-commit files, paths, sizes, and statistics are identical across both tables; \
             only the AMT commitInfo carries lastManifestCommit, which its readers require."
                .to_string(),
            "Every commit adding files carries the delta.rowTracking high-water mark as a \
             top-level domainMetadata action; the AMT manifest commit also carries it inside its \
             checkpoint action. Both tables set the materialized row ID and row commit version \
             column names."
                .to_string(),
            "Every commitInfo carries dataChange and every add carries tightStats, as the AMT \
             RFC requires."
                .to_string(),
            "AMT leaf manifests hold files_per_leaf ADDED data entries with per-file \
             content_stats and row-tracking fields inherited from their root DataManifest \
             entry; root entries hold the per-leaf aggregates (min of mins, max of maxes, \
             summed counts) with tightStats."
                .to_string(),
            "The selective_skip threshold clears every key-matched file's measure maximum by \
             at least two ulps, so the JSON literal's 1-ulp parse accuracy cannot flip data \
             skipping."
                .to_string(),
            "The classic checkpoint is a single-row-group parquet file at these sizes, so \
             checkpoint reads cannot row-group skip."
                .to_string(),
            "The AMT table's checksum statistics come from commit replay, which does not read \
             the content tree, so they cover only the tail commits' files."
                .to_string(),
            "item substitutes numeric placeholder columns where TPC-DS item has string columns."
                .to_string(),
            "Add stats and AMT content_stats use the physical column names (col-NNNN); query \
             predicates use the logical names."
                .to_string(),
        ],
        generation_ms: GenerationMs {
            classic: classic.0.as_millis(),
            amt: amt.0.as_millis(),
        },
        disk_bytes: DiskBytes {
            classic: classic.1,
            amt: amt.1,
        },
    };
    let path = dir.join("fixture.json");
    let json = serde_json::to_string_pretty(&fixture)
        .map_err(|e| KernelError::generic(format!("failed to serialize fixture.json: {e}")))?;
    fs::write(&path, json + "\n")
        .map_err(|e| KernelError::generic(format!("failed to write {}: {e}", path.display())))
}

/// Whether `dir` already holds a fixture.json for `params` at the current generator version.
fn fixture_is_current(dir: &Path, params: &FixtureParams) -> bool {
    let Ok(existing) = fs::read(dir.join("fixture.json")) else {
        return false;
    };
    let Ok(existing) = serde_json::from_slice::<serde_json::Value>(&existing) else {
        return false;
    };
    let Ok(params_json) = serde_json::to_value(params) else {
        return false;
    };
    existing["generator_version"] == json!(GENERATOR_VERSION) && existing["params"] == params_json
}

// === Grids ===

/// A full fixture param set for `shape`.
fn params_for(
    shape: &'static str,
    num_files: usize,
    stat_cols: usize,
    files_per_leaf: usize,
    tail_commits: usize,
    layout: &'static str,
) -> FixtureParams {
    FixtureParams {
        shape,
        num_files,
        stat_cols,
        files_per_leaf,
        tail_commits,
        layout,
        seed: 42,
    }
}

/// The fixture params of a grid. Identical param sets are deduplicated.
fn grid_params(grid: &str) -> Vec<FixtureParams> {
    let mut params: Vec<FixtureParams> = Vec::new();
    let mut push = |candidate: FixtureParams| {
        if !params.contains(&candidate) {
            params.push(candidate);
        }
    };
    match grid {
        "smoke" => {
            for (shape, stat_cols) in [("store_sales", 23usize), ("item", 22)] {
                for tail in [0usize, 2] {
                    push(params_for(shape, 1000, stat_cols, 256, tail, "clustered"));
                }
            }
        }
        "core" => {
            for num_files in [1000usize, 10_000, 100_000] {
                for stat_cols in [4usize, 8, 16, 23] {
                    push(params_for(
                        "store_sales",
                        num_files,
                        stat_cols,
                        256,
                        0,
                        "clustered",
                    ));
                }
                for files_per_leaf in [64usize, 256, 1024] {
                    push(params_for(
                        "store_sales",
                        num_files,
                        23,
                        files_per_leaf,
                        0,
                        "clustered",
                    ));
                }
            }
            for shape in ["store_sales", "catalog_sales", "inventory", "item"] {
                for tail in [0usize, 5] {
                    push(params_for(
                        shape,
                        10_000,
                        shape_by_id(shape).columns.len(),
                        256,
                        tail,
                        "clustered",
                    ));
                }
            }
        }
        "full" => {
            for candidate in grid_params("core") {
                push(candidate);
            }
            for shape in ["store_sales", "catalog_sales", "inventory", "item"] {
                for tail in [0usize, 5] {
                    push(params_for(
                        shape,
                        10_000,
                        shape_by_id(shape).columns.len(),
                        256,
                        tail,
                        "random",
                    ));
                }
            }
        }
        other => panic!("unknown AMT_BENCH_GRID {other} (expected smoke, core, or full)"),
    }
    params
}

/// The fixture directory name: the id with its slashes replaced by underscores.
fn fixture_dir_name(params: &FixtureParams) -> String {
    params.id().replace('/', "_")
}

/// Generates one fixture: both tables, their fixture.json, and the per-table timings.
fn generate_fixture(root: &Path, params: &FixtureParams) -> crate::Result<()> {
    let dir = root.join(fixture_dir_name(params));
    let model = build_model(params.clone());
    let table_root = Url::from_directory_path(&dir)
        .map_err(|_| KernelError::generic(format!("bad fixture dir {}", dir.display())))?;
    // Restart from scratch: a stale fixture of different params must not survive.
    if dir.exists() {
        fs::remove_dir_all(&dir)
            .map_err(|e| KernelError::generic(format!("failed to clear {}: {e}", dir.display())))?;
    }
    for table in ["classic", "amt"] {
        fs::create_dir_all(dir.join(table).join("_delta_log"))
            .map_err(|e| KernelError::generic(format!("failed to create {table} dir: {e}")))?;
    }

    let classic_root = table_root.join("classic/").map_err(KernelError::from)?;
    let amt_root = table_root.join("amt/").map_err(KernelError::from)?;
    let spec = table_spec(params, &classic_root, false)?;
    let classic = write_classic_table(&dir.join("classic"), &model, &spec, &classic_root)?;
    let spec = table_spec(params, &amt_root, true)?;
    let amt = write_amt_table(&dir.join("amt"), &model, &spec, &amt_root)?;

    write_fixture_json(&dir, &model, classic, amt)?;
    println!(
        "{}: classic {} ms / {} bytes, amt {} ms / {} bytes, version {}",
        params.id(),
        classic.0.as_millis(),
        classic.1,
        amt.0.as_millis(),
        amt.1,
        INITIAL_COMMIT_VERSION + params.tail_commits as u64,
    );
    Ok(())
}

/// The benchmark root directory, overridable with `AMT_BENCH_ROOT`.
fn bench_root() -> PathBuf {
    std::env::var("AMT_BENCH_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/amt-planning")
        })
}

/// Generates the fixtures of the requested grid.
///
/// Deliberately not a `#[tokio::test]`: the fully synchronous engine's object-store I/O hands
/// blocking work to the ambient tokio runtime when one is entered, which deadlocks the scan; with
/// no runtime context the store runs the work inline.
#[test]
#[ignore]
fn generate_amt_planning_fixtures() {
    let root = bench_root();
    fs::create_dir_all(&root).expect("create AMT_BENCH_ROOT");
    let grid = std::env::var("AMT_BENCH_GRID").unwrap_or_else(|_| "smoke".to_string());
    let only = std::env::var("AMT_BENCH_ONLY").ok();
    for params in grid_params(&grid) {
        let dir_name = fixture_dir_name(&params);
        // Match on the directory name, like the bench's `AMT_BENCH_ONLY`, so one filter value
        // works for both.
        if let Some(only) = &only
            && !dir_name.contains(only)
        {
            continue;
        }
        let dir = root.join(&dir_name);
        if fixture_is_current(&dir, &params) {
            println!("{}: up to date, skipping", params.id());
            continue;
        }
        generate_fixture(&root, &params).expect("generate fixture");
    }
}

// === Correctness gate ===

/// The kernel scalar for a `fixture.json` predicate value of column type `ty`.
fn scalar_from_json(value: &serde_json::Value, ty: KernelDataType) -> Scalar {
    match ty {
        KernelDataType::INTEGER => Scalar::Integer(value.as_i64().expect("int literal") as i32),
        KernelDataType::LONG => Scalar::Long(value.as_i64().expect("long literal")),
        KernelDataType::DOUBLE => Scalar::Double(value.as_f64().expect("double literal")),
        other => panic!("unexpected column type {other}"),
    }
}

/// Converts `fixture.json`'s predicate terms into the kernel predicate the bench builds, over the
/// logical column names. `None` for the empty (`full`) predicate.
fn predicate_from_json(
    terms: &[serde_json::Value],
    schema: &SchemaRef,
) -> KernelResult<Option<Pred>> {
    let preds = terms
        .iter()
        .map(|term| {
            let logical = term["column"]
                .as_str()
                .ok_or_else(|| KernelError::generic("predicate term without a column"))?;
            let ty = schema
                .field(logical)
                .ok_or_else(|| KernelError::generic(format!("unknown column {logical}")))?
                .data_type()
                .clone();
            let column = Expression::column([logical]);
            let literal = |key: &str| scalar_from_json(&term[key], ty.clone());
            match term["op"].as_str() {
                Some("eq") => Ok(Pred::eq(column, literal("value"))),
                Some("lt") => Ok(Pred::lt(column, literal("value"))),
                Some("le") => Ok(Pred::le(column, literal("value"))),
                Some("gt") => Ok(Pred::gt(column, literal("value"))),
                Some("ge") => Ok(Pred::ge(column, literal("value"))),
                Some("between") => Ok(Pred::and(
                    Pred::ge(column.clone(), literal("lo")),
                    Pred::le(column, literal("hi")),
                )),
                other => Err(KernelError::generic(format!("unknown op {other:?}"))),
            }
        })
        .collect::<KernelResult<Vec<_>>>()?;
    Ok((!preds.is_empty()).then(|| Pred::and_from(preds)))
}

/// The paths `scan` selects, sorted.
fn selected_paths(scan: &Scan, engine: &dyn Engine) -> crate::Result<Vec<String>> {
    let mut paths = Vec::new();
    for metadata in scan.scan_metadata(engine)? {
        paths = metadata?.visit_scan_files(paths, |paths: &mut Vec<String>, file| {
            paths.push(file.path.to_string())
        })?;
    }
    paths.sort();
    Ok(paths)
}

/// Generates a small fixture into a tempdir and checks, for both formats, that the tables load at
/// the same version with the model's row-tracking high-water mark, that every commit after
/// version 0 reports a data change (with `declarative-cdf-in-dev`, which commit summaries
/// require), and that every query's data-skipped file set equals
/// `expected_paths`. The random-layout cases broaden coverage to the random band layout and a
/// second double-measure shape; the narrow-stats case covers columns without statistics.
#[rstest]
#[case::store_sales_clustered("store_sales", 50, 23, 8, 2, "clustered")]
#[case::store_sales_narrow_stats("store_sales", 50, 4, 8, 2, "clustered")]
#[case::catalog_sales_random("catalog_sales", 50, 34, 8, 2, "random")]
#[case::inventory_random_tail0("inventory", 50, 4, 8, 0, "random")]
#[case::item_clustered("item", 50, 22, 8, 1, "clustered")]
fn fixture_formats_agree_with_the_model(
    #[case] shape_id: &'static str,
    #[case] num_files: usize,
    #[case] stat_cols: usize,
    #[case] files_per_leaf: usize,
    #[case] tail_commits: usize,
    #[case] layout: &'static str,
) {
    let params = FixtureParams {
        shape: shape_id,
        num_files,
        stat_cols,
        files_per_leaf,
        tail_commits,
        layout,
        seed: 42,
    };
    let tmp = tempfile::tempdir().expect("tempdir");
    generate_fixture(tmp.path(), &params).expect("generate fixture");
    let dir = tmp.path().join(fixture_dir_name(&params));
    let fixture: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.join("fixture.json")).expect("read fixture.json"))
            .expect("parse fixture.json");
    let version: Version = fixture["version"].as_u64().expect("version");
    let total_rows: i64 = build_model(params.clone())
        .files
        .iter()
        .map(|file| file.num_records)
        .sum();
    // The logical schema the bench rebuilds from the fixture's column list.
    let shape = params.shape();
    let schema: SchemaRef = Arc::new(
        StructType::try_new(shape.columns.iter().enumerate().map(|(index, column)| {
            cm_field(
                column.logical,
                (index + 1) as i64,
                &physical_name(index),
                column_type(column.ty),
            )
        }))
        .expect("schema"),
    );

    for (format, subdir) in [("classic", "classic/"), ("amt", "amt/")] {
        let table_root = Url::from_directory_path(dir.join(subdir)).expect("table URL");
        // GIVEN: the generated table of this format.
        // WHEN: loading a snapshot at the fixture version, summarizing its commits, and scanning
        // it with each fixture query, with data skipping enabled.
        // THEN: the version matches the fixture, the high-water mark is the last assigned row ID,
        //    every commit after version 0 changes data, and every query selects exactly its
        //    expected paths.
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .at_version(version)
            .build(&engine)
            .unwrap_or_else(|e| panic!("{format} snapshot load failed: {e}"));
        assert_eq!(
            snapshot.version(),
            version,
            "{format} table is not at the fixture version"
        );
        assert_eq!(
            snapshot
                .reader()
                .get_row_tracking_high_water_mark(&engine)
                .unwrap_or_else(|e| panic!("{format} high-water mark: {e}")),
            Some(total_rows - 1),
            "{format}: the row-tracking high-water mark must be the last assigned row ID"
        );
        #[cfg(feature = "declarative-cdf-in-dev")]
        assert_commits_change_data(format, &table_root, version, &engine);

        for query in fixture["queries"].as_array().unwrap() {
            let name = query["name"].as_str().unwrap();
            let expected = query["expected_paths"]
                .as_array()
                .unwrap()
                .iter()
                .map(|path| path.as_str().unwrap().to_string())
                .collect::<Vec<_>>();
            let predicate = predicate_from_json(
                query["predicate"]
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or(&[]),
                &schema,
            )
            .expect("predicate");
            for stats in [StatsOptions::all_struct(), StatsOptions::json_only()] {
                let mut builder = snapshot.clone().scan_builder().with_stats(stats.clone());
                if let Some(predicate) = &predicate {
                    builder = builder.with_predicate(Arc::new(predicate.clone()));
                }
                let scan = builder
                    .build()
                    .unwrap_or_else(|e| panic!("{format} scan {name}: {e}"));
                assert_eq!(
                    selected_paths(&scan, &engine)
                        .unwrap_or_else(|e| panic!("{format} scan {name}: {e}")),
                    expected,
                    "{format}: query {name} (stats {stats:?}) must select the expected files"
                );
            }
        }
    }
}

/// Asserts that every commit of the table at `table_root` after version 0, up to `version`,
/// reports a data change in its commit summary.
#[cfg(feature = "declarative-cdf-in-dev")]
fn assert_commits_change_data(
    format: &str,
    table_root: &Url,
    version: Version,
    engine: &SyncEngine,
) {
    let state_before = Snapshot::builder_for(table_root.as_str())
        .at_version(0)
        .build(engine)
        .unwrap_or_else(|e| panic!("{format} snapshot at version 0: {e}"))
        .table_state();
    let summaries = CommitRange::builder_for(table_root.as_str(), INITIAL_COMMIT_VERSION)
        .with_end_version(version)
        .build(engine)
        .unwrap_or_else(|e| panic!("{format} commit range: {e}"))
        .commit_summaries(engine, Some(&state_before))
        .unwrap_or_else(|e| panic!("{format} commit summaries: {e}"));
    assert_eq!(summaries.len() as u64, version);
    for summary in &summaries {
        assert_eq!(
            summary.has_data_change(),
            Some(true),
            "{format}: commit {} must report a data change",
            summary.version()
        );
    }
}

// === Model invariants ===

/// Kernel compares the exactly stored file maxima against the fixture's predicate literal, which
/// serde_json parses within 1 ulp, while the model records the exact threshold. A 1-ulp parse
/// error of the `selective_skip` threshold must therefore not change which files it selects. The
/// integer case checks a measure whose JSON literals parse exactly.
#[rstest]
#[case::store_sales_clustered_double("store_sales", 50, 23, 2, "clustered")]
#[case::catalog_sales_random_double("catalog_sales", 200, 34, 0, "random")]
#[case::inventory_random_integer("inventory", 200, 4, 0, "random")]
fn selective_skip_threshold_survives_json_float_parsing(
    #[case] shape_id: &'static str,
    #[case] num_files: usize,
    #[case] stat_cols: usize,
    #[case] tail_commits: usize,
    #[case] layout: &'static str,
) {
    let params = FixtureParams {
        shape: shape_id,
        num_files,
        stat_cols,
        files_per_leaf: 8,
        tail_commits,
        layout,
        seed: 42,
    };
    let model = build_model(params);
    let shape = model.shape;
    // GIVEN: the model's selective_skip predicate.
    // WHEN: selecting files at the exact threshold and, for a double measure, at threshold
    //    perturbations of one ulp either way (the JSON parse error bound).
    // THEN: every perturbation selects the same non-empty file set.
    let key_value = point_value(shape, &model.files);
    let threshold = measure_threshold(shape, &model.files, &key_value);
    let key_term = Term::Compare {
        col: shape.key_col,
        op: "eq",
        value: key_value,
    };
    let measure_term = |value: StatValue| Term::Compare {
        col: shape.measure_col,
        op: "gt",
        value,
    };
    let selected = |terms: &[Term]| {
        selected_files(&model.files, terms)
            .map(|index| model.files[index].path.clone())
            .collect::<BTreeSet<_>>()
    };
    let exact = selected(&[key_term.clone(), measure_term(threshold.clone())]);
    assert!(
        !exact.is_empty(),
        "{shape_id}: selective_skip must keep at least one file"
    );
    if shape.columns[shape.measure_col].ty == ColType::Double {
        let StatValue::Double(thr) = threshold else {
            panic!("{shape_id}: double measure must carry a double threshold")
        };
        let ulp = thr.abs().next_up() - thr.abs();
        for delta in [-ulp, ulp] {
            let perturbed = selected(&[
                key_term.clone(),
                measure_term(StatValue::Double(thr + delta)),
            ]);
            assert_eq!(
                perturbed, exact,
                "{shape_id}: a 1-ulp parse error of the threshold changes the selected set"
            );
        }
    }
}
