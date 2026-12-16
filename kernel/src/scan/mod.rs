//! Build and execute reads over a Delta table snapshot.
//!
//! Start with [`Snapshot::scan_builder`](crate::Snapshot::scan_builder) to create a
//! [`ScanBuilder`]. Configure the projected
//! columns with [`ScanBuilder::with_schema`] and optional data skipping with
//! [`ScanBuilder::with_predicate`], then call [`ScanBuilder::build`] to obtain a [`Scan`].
//! The scan reads the table version captured by the snapshot.
//!
//! Choose an execution path based on who will read the data files:
//!
//! - [`Scan::execute`] reads files through the supplied [`Engine`], applies the per-file transforms
//!   and deletion vectors, and returns batches of logical table data.
//! - [`Scan::scan_metadata`] returns [`ScanMetadata`] for connectors that schedule their own reads.
//!   Use [`ScanMetadata::visit_scan_files`] to consume file metadata. The connector handles file
//!   reads, physical-to-logical transforms, and deletion vectors as described in [`state`].
//!
//! # Example
//!
//! Read every column using an existing snapshot and engine:
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use delta_kernel::{Engine, Result, SnapshotRef};
//! # fn read(snapshot: SnapshotRef, engine: Arc<dyn Engine>) -> Result<()> {
//! let scan = snapshot.scan_builder().build()?;
//! for batch in scan.execute(engine)? {
//!     let batch = batch?;
//!     println!("Read {} rows", batch.len());
//! }
//! # Ok(())
//! # }
//! ```
//!
//! The [scan guide](https://docs.delta.io/kernel/rust/reading/building_a_scan.html) develops the
//! connector workflow with projection, predicates, and execution examples.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use delta_kernel_derive::internal_api;
use itertools::Itertools;
use tracing::{debug, info, warn};
use url::Url;

use self::data_skipping::as_checkpoint_skipping_predicate;
use self::log_replay::{get_scan_metadata_transform_expr, scan_action_iter};
use crate::actions::deletion_vector::{
    DeletionVectorDescriptor, deletion_treemap_to_bools, split_vector,
};
use crate::actions::{ADD_FIELD, ADD_NAME, Add, REMOVE_FIELD, SIDECAR_FIELD};
use crate::cancellation::{CancellableIterator, CancellationTokenRef};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::content_tree::AmtStatsRequest;
use crate::engine::CancellableEngine;
use crate::engine_data::FilteredEngineData;
use crate::expressions::{
    ColumnName, ExpressionRef, MapToStructOptions, Predicate, PredicateRef, column_name,
};
use crate::kernel_predicates::{
    DefaultKernelPredicateEvaluator, EmptyColumnResolver, KernelPredicateEvaluator as _,
};
use crate::log_replay::{ActionsBatch, HasSelectionVector};
use crate::log_segment::{
    ActionsWithCheckpointInfo, CheckpointReadInfo, CheckpointReadOptions, LogSegment,
};
use crate::log_segment_files::LogSegmentFiles;
use crate::metrics::events::emit_scan_metadata_completed;
#[cfg(feature = "declarative-plans")]
use crate::metrics::{
    MetadataPlanningReport, ScanPlanOutcome, ScanPlanReport, emit_scan_plan_completed,
};
use crate::metrics::{MetricId, ScanType};
use crate::parallel::sequential_phase::SequentialPhase;
#[cfg(feature = "declarative-plans")]
use crate::plans::ir::plan::Plan;
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, CLUSTERING_PROVIDER_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME,
    ScanLogReplayProcessor,
};
use crate::scan::metrics::ScanMetrics;
use crate::scan::state_info::StateInfo;
use crate::schema::{
    ArrayType, DataType, MapType, PrimitiveType, Schema, SchemaRef, StructField, StructType,
    ToSchema as _, lazy_schema_ref, schema_ref,
};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{ColumnMappingMode, Operation};
use crate::transforms::{ExpressionTransform, SchemaTransform, transform_output_type};
use crate::utils::{FoldWithOption as _, IteratorExt, require};
use crate::{
    DeltaError, Engine, EngineData, Error, FileMeta, KernelError, KernelResult,
    KernelResultIterator, Result, ResultIterator, SnapshotRef, Version,
};

pub(crate) mod data_skipping;
pub(crate) mod field_classifiers;
pub mod log_replay;
pub(crate) mod metrics;
#[cfg(feature = "declarative-plans")]
pub(crate) mod scan_plan;
pub mod state;
pub(crate) mod state_info;
pub(crate) mod transform_spec;

#[cfg(test)]
pub(crate) mod test_utils;

#[cfg(test)]
mod tests;

pub(crate) static COMMIT_READ_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (&ADD_FIELD),
    (&REMOVE_FIELD),
};
pub(crate) static CHECKPOINT_READ_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (&ADD_FIELD),
};

pub use crate::table_configuration::StatsOutputSchemas;

/// Initial checkpoint projection without JSON `add.stats`.
/// Discovery restores JSON stats when structured stats cannot satisfy the scan.
pub(crate) static CHECKPOINT_READ_SCHEMA_NO_JSON_STATS: LazyLock<SchemaRef> = LazyLock::new(|| {
    let add_schema = Add::to_schema();
    schema_ref! {
        nullable ADD_NAME: {
            ..(add_schema.fields().filter(|f| f.name() != "stats")),
        },
    }
});
static PARALLEL_CHECKPOINT_READ_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (&ADD_FIELD),
    (&REMOVE_FIELD),
    (&SIDECAR_FIELD),
};
static PARALLEL_CHECKPOINT_READ_SCHEMA_NO_JSON_STATS: LazyLock<SchemaRef> = LazyLock::new(|| {
    let add_schema = Add::to_schema();
    schema_ref! {
        nullable ADD_NAME: {
            ..(add_schema.fields().filter(|f| f.name() != "stats")),
        },
        (&REMOVE_FIELD),
        (&SIDECAR_FIELD),
    }
});
#[allow(unused)]
pub use crate::parallel::parallel_scan_metadata::{
    AfterSequentialScanMetadata, ParallelScanMetadata, ParallelState, SequentialScanMetadata,
};

/// Configures structured-stats output and JSON synthesis in scan metadata.
/// Imperative scans pass existing JSON through for commits and checkpoints without compatible
/// structured stats unless stats are disabled.
///
/// Declarative metadata plans emit JSON stats only when JSON output is requested. JSON requests
/// without structured output disable stats and partition pruning; statically-unsatisfiable
/// predicates still skip the scan. The data-row predicate and imperative metadata path are
/// unchanged.
///
/// Most consumers should pick one of the named constructors:
/// - [`Self::json_only`] (default) -- JSON stats only.
/// - [`Self::all_struct`] -- all struct stats without JSON synthesis. Declarative plans omit JSON;
///   imperative scans pass existing JSON through except on compatible checkpoints.
/// - [`Self::struct_columns`] -- selected struct stats with the same JSON behavior.
/// - [`Self::all`] -- both representations.
/// - [`Self::none`] -- neither, AND disables internal data skipping. Unlike the other four
///   constructors, this is the only one that stops kernel from reading stats from parquet at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatsOptions {
    /// Whether to emit JSON stats in declarative metadata plans. Source JSON is retained when its
    /// field exists; otherwise compatible native stats containing `numRecords` are serialized.
    /// Structured output independently prefers compatible native stats. Selection uses source
    /// schemas; NULL rows do not fall back to another representation. When false, declarative
    /// plans omit JSON stats from every source.
    ///
    /// Imperative scans use this flag only for synthesis from structured checkpoint stats;
    /// existing JSON from commits and checkpoints without compatible structured stats passes
    /// through unless stats are disabled.
    pub(crate) synthesize_json: bool,

    /// Which struct stats columns to request in `stats_parsed`.
    pub(crate) struct_stats: StructStats,

    /// Whether a VARIANT column's min/max statistic is requested. See
    /// [`Self::with_variant_min_max_stats`].
    pub(crate) variant_min_max: bool,

    /// Whether Geometry bounding-box statistics are requested. See
    /// [`Self::with_geometry_min_max_stats`].
    #[cfg(feature = "geo-type-in-dev")]
    pub(crate) geometry_min_max: bool,

    /// Columns whose collation bounds are requested, by collation identifier. See
    /// [`Self::with_collation_stats`].
    pub(crate) collation_stats: BTreeMap<String, Vec<ColumnName>>,
}

/// Controls which struct stats columns appear in `stats_parsed`.
///
/// Indexed columns are non-partition data columns named by `delta.dataSkippingStatsColumns`, or,
/// when that property is absent, the first `delta.dataSkippingNumIndexedCols` leaf columns (32 by
/// default). Extra-indexed columns fall outside that set but are known by the connector to have
/// stats, for example because another writer generated them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StructStats {
    /// Don't emit `stats_parsed`. Imperative scans still read predicate-referenced stats for
    /// internal data skipping unless the caller picked [`StatsOptions::none`], which
    /// disables stats reading entirely.
    None,
    /// Emit all indexed columns, plus the `extra_indexed` columns.
    ///
    /// Clustering columns outside these sets are not added automatically.
    AllIndexed {
        /// Columns outside the indexed set that may have on-disk stats. Names that cannot be
        /// resolved are omitted with a warning. Missing per-file values read as NULL and do not
        /// prune.
        extra_indexed: Vec<ColumnName>,
    },
    /// Emit only the `requested` data columns, regardless of the table's indexed set.
    /// Predicate-only statistics may still be read for data skipping but are not returned.
    Columns {
        /// Columns to request, even outside the indexed set. Names that cannot be resolved return
        /// an error. Missing per-file values read as NULL and do not prune.
        requested: Vec<ColumnName>,
    },
}

impl Default for StatsOptions {
    /// JSON only, no struct stats.
    fn default() -> Self {
        Self {
            synthesize_json: true,
            struct_stats: StructStats::None,
            variant_min_max: false,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max: false,
            collation_stats: BTreeMap::new(),
        }
    }
}

impl StatsOptions {
    /// Whether JSON statistics output is requested.
    pub fn synthesize_json(&self) -> bool {
        self.synthesize_json
    }

    /// Requested structured-statistics columns.
    pub fn struct_stats(&self) -> &StructStats {
        &self.struct_stats
    }

    /// Whether VARIANT min/max statistics are requested.
    pub fn variant_min_max(&self) -> bool {
        self.variant_min_max
    }

    /// Whether Geometry bounding-box statistics are requested.
    #[cfg(feature = "geo-type-in-dev")]
    pub fn geometry_min_max(&self) -> bool {
        self.geometry_min_max
    }

    /// JSON only. Equivalent to [`Default::default`].
    pub fn json_only() -> Self {
        Self::default()
    }

    /// All struct stats without JSON synthesis. Declarative metadata plans omit JSON stats.
    /// Imperative scans omit JSON for compatible checkpoints and otherwise pass existing JSON
    /// through.
    pub fn all_struct() -> Self {
        Self {
            synthesize_json: false,
            struct_stats: StructStats::AllIndexed {
                extra_indexed: Vec::new(),
            },
            ..Self::default()
        }
    }

    /// Returns struct stats for only `cols`, regardless of the table's indexed set, with the JSON
    /// behavior of [`Self::all_struct`].
    /// Predicate-only statistics may still be read for data skipping but are not returned.
    ///
    /// Names that cannot be resolved return an error. Missing per-file values read as NULL and do
    /// not prune.
    pub fn struct_columns(cols: Vec<ColumnName>) -> Self {
        Self {
            synthesize_json: false,
            struct_stats: StructStats::Columns { requested: cols },
            ..Self::default()
        }
    }

    /// Returns struct stats for all indexed columns and `extra_indexed`, with the JSON behavior of
    /// [`Self::all_struct`].
    ///
    /// Extra-indexed columns bypass the table's configured indexed set. Missing on-disk stats read
    /// as NULL and do not prune; names that cannot be resolved are ignored with a warning.
    pub fn all_struct_with_extra_indexed(extra_indexed: Vec<ColumnName>) -> Self {
        Self {
            synthesize_json: false,
            struct_stats: StructStats::AllIndexed { extra_indexed },
            ..Self::default()
        }
    }

    /// Both JSON and struct stats. Pays for both representations.
    pub fn all() -> Self {
        Self {
            struct_stats: StructStats::AllIndexed {
                extra_indexed: Vec::new(),
            },
            ..Self::default()
        }
    }

    /// **Disables all stats work**: no stats output, no internal data skipping (even
    /// when a predicate is set). Kernel reads no stats columns from parquet at all.
    /// Use when the engine handles its own pruning.
    ///
    /// To get internal predicate-based skipping, use [`Self::all_struct`]. Imperative scans also
    /// support skipping without `stats_parsed` output via [`Self::json_only`].
    pub fn none() -> Self {
        Self {
            synthesize_json: false,
            ..Self::default()
        }
    }

    /// Requests each VARIANT column's min/max statistic in the `minValues` and `maxValues` of
    /// `stats_parsed`, typed as the variant's physical struct. Off by default.
    ///
    /// The statistic is itself a VARIANT value, so kernel never prunes with it. It requires struct
    /// stats without JSON synthesis, such as [`Self::all_struct`]; [`ScanBuilder::build`] rejects
    /// any other combination.
    ///
    /// The protocol encodes the statistic in the stats JSON as a z85 string of the unshredded
    /// variant, and kernel does not implement that encoding: for commits, and for checkpoints
    /// without compatible `stats_parsed`, the engine's [`ParseJson`] must decode it. A compatible
    /// checkpoint's `stats_parsed` stores the statistic as its physical struct, which kernel reads
    /// directly. If `stats_parsed` omits it, as kernel-written checkpoints do, it reads as null.
    ///
    /// With the default engine, a [`ParseJson`] failure on any file's statistic nulls the stats of
    /// every file in that batch, so kernel cannot prune those files either.
    ///
    /// [`ParseJson`]: crate::expressions::ParseJsonExpression
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    #[internal_api]
    pub(crate) fn with_variant_min_max_stats(mut self, include: bool) -> Self {
        self.variant_min_max = include;
        self
    }

    /// Requests Geometry bounding-box corner points in `stats_parsed.minValues` and
    /// `stats_parsed.maxValues`, retaining each column's logical Geometry type and CRS. Off by
    /// default; Geography bounds are not included.
    ///
    /// The corner-point statistics encoding is experimental; see the
    /// [geospatial RFC](https://github.com/delta-io/delta/issues/4725). It is gated by `geo-type-in-dev`.
    ///
    /// Kernel does not use these bounds for spatial pruning. This option requires struct stats
    /// without JSON synthesis, such as [`Self::all_struct`]; [`ScanBuilder::build`] rejects any
    /// other combination.
    ///
    /// The engine passed to [`Scan::scan_metadata`] or another scan execution API must support
    /// Geometry statistics. Its [`ParseJson`] must decode WKT bounds, and its Parquet handler must
    /// read WKB bounds into the same logical Geometry type. If the footer schema reports Binary,
    /// the Parquet handler must validate the file's Geometry annotation and CRS. Kernel does not
    /// check engine capability or prescribe an in-memory representation.
    ///
    /// [`ParseJson`]: crate::expressions::ParseJsonExpression
    #[cfg(feature = "geo-type-in-dev")]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    #[internal_api]
    pub(crate) fn with_geometry_min_max_stats(mut self, include: bool) -> Self {
        self.geometry_min_max = include;
        self
    }

    /// Requests the min/max bounds that writers recorded for `columns` under `collation`.
    /// `collation` is the exact `provider.name.version` identifier of the bounds, such as
    /// `icu.UNICODE_CI.75.1`. Repeated calls for one collation add to its columns.
    ///
    /// Kernel's own predicates compare strings by their UTF-8 bytes and never use these bounds.
    /// A connector skips files with them:
    ///
    /// - From scan metadata. A scan that requests struct stats without JSON stats, such as
    ///   [`Self::all_struct`], also returns the bounds, in `stats_parsed` at
    ///   `statsWithCollation.<collation>.{minValues,maxValues}.<column>`. `<collation>` is a single
    ///   field, and `<column>` is the column's physical name. [`ScanBuilder::stats_output_schemas`]
    ///   includes them. A scan that also requests JSON stats, such as [`Self::all`], returns the
    ///   bounds only there.
    /// - Through an opaque predicate. In a scan with a predicate, an [`OpaquePredicateOp`] reaches
    ///   the bounds in its `as_data_skipping_predicate`, through `get_min_stat_with_collation` and
    ///   `get_max_stat_with_collation` of the [`DataSkippingPredicateEvaluator`]. Declarative
    ///   metadata plans do not skip files this way.
    ///
    /// A scan that reads no other statistics reads no bounds.
    ///
    /// Only non-partition STRING columns have such bounds; any other column is ignored. Bounds
    /// that a file, or the struct statistics of a checkpoint, do not record under `collation`
    /// read as NULL.
    ///
    /// [`OpaquePredicateOp`]: crate::expressions::OpaquePredicateOp
    /// [`DataSkippingPredicateEvaluator`]: crate::kernel_predicates::DataSkippingPredicateEvaluator
    pub fn with_collation_stats(
        mut self,
        collation: impl Into<String>,
        columns: impl IntoIterator<Item = ColumnName>,
    ) -> Self {
        let requested = self.collation_stats.entry(collation.into()).or_default();
        requested.extend(columns);
        self
    }

    /// JSON synthesis must preserve native stats outside the requested structured output.
    #[cfg(feature = "declarative-plans")]
    pub(crate) fn json_synthesis_schema(
        &self,
        config: &TableConfiguration,
    ) -> KernelResult<Option<SchemaRef>> {
        if !self.synthesize_json {
            return Ok(None);
        }
        let columns = config
            .physical_data_schema_without_partition_columns()
            .leaves(None);
        let builder = config
            .stats_schema_builder()
            .with_required_physical_columns(Some(columns.as_ref().0))
            .with_variant_min_max(self.variant_min_max);
        #[cfg(feature = "geo-type-in-dev")]
        let builder = builder.with_geometry_min_max(self.geometry_min_max);
        builder.build().map(Some)
    }

    /// Checks that the options form a supported combination.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::Unsupported`] if VARIANT or Geometry min/max stats are requested
    /// without struct stats output or with JSON stats synthesis.
    pub(crate) fn validate(&self) -> KernelResult<()> {
        for (include, option) in [
            (self.variant_min_max, "with_variant_min_max_stats"),
            #[cfg(feature = "geo-type-in-dev")]
            (self.geometry_min_max, "with_geometry_min_max_stats"),
        ] {
            if !include {
                continue;
            }
            require!(
                !matches!(self.struct_stats, StructStats::None),
                KernelError::unsupported(format!(
                    "StatsOptions::{option} requires struct stats output"
                ))
            );
            require!(
                !self.synthesize_json,
                KernelError::unsupported(format!(
                    "StatsOptions::{option} cannot be combined with JSON stats synthesis"
                ))
            );
        }
        Ok(())
    }
}

/// Where Kernel got a typed column in a [`ScanMetadata`] batch.
///
/// See [`ScanMetadata::partition_values_source`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParsedColumnSource {
    /// Read from the checkpoint's own typed column. `TIMESTAMP` values are fixed instants that the
    /// timezone setting does not change.
    Checkpoint,
    /// Built by Kernel from the raw action field. For partition values this is the
    /// `add.partitionValues` string map, so offset-less `TIMESTAMP` values depend on
    /// [`PartitionValuesOptions::with_timestamp_timezone`].
    Derived,
}

/// Engine-facing partition value options. Pass to scan builders, such as [`ScanBuilder`] and
/// [`crate::incremental_scan::IncrementalScanBuilder`], to control partition-column related
/// behavior.
///
/// Note: Not all scans support every option. See each scan builder's documentation for limitations.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartitionValuesOptions {
    /// Whether to emit the typed `partitionValues_parsed` struct column.
    pub(crate) parsed_struct: bool,
    /// Timezone used to interpret offset-less `TIMESTAMP` partition strings.
    pub(crate) timestamp_timezone: Option<String>,
}

impl PartitionValuesOptions {
    /// Whether typed partition-value output is requested.
    pub fn parsed_struct(&self) -> bool {
        self.parsed_struct
    }

    /// Explicit timezone used to interpret TIMESTAMP partition strings.
    pub fn timestamp_timezone(&self) -> Option<&str> {
        self.timestamp_timezone.as_deref()
    }

    /// Raw string map only, no typed struct. Equivalent to [`Default::default`].
    pub fn string_map_only() -> Self {
        Self::default()
    }

    /// When this is called, the read output gains a `partitionValues_parsed` struct column with one
    /// typed nullable field per partition column, using physical names. Fields follow table schema
    /// order restricted to partition columns, which can differ from the order in metadata's
    /// `partitionColumns`.
    /// On non-partitioned tables the column is omitted. Values come directly from the checkpoint's
    /// native `partitionValues_parsed` column when present and compatible, otherwise from parsing
    /// the string map. [`ScanMetadata::partition_values_source`] reports which one a batch used.
    pub fn with_struct() -> Self {
        Self {
            parsed_struct: true,
            timestamp_timezone: None,
        }
    }

    /// Interpret offset-less `TIMESTAMP` values in `add.partitionValues` using
    /// `timestamp_timezone` when no compatible `add.partitionValues_parsed` exists.
    /// The provided timezone must match the timezone used to write those offset-less values.
    ///
    /// `timestamp_timezone` must be an IANA timezone identifier recognized by Kernel, a normalized
    /// fixed offset in `+HH:MM[:SS]` or `-HH:MM[:SS]` form, or `Z` for UTC. The exact uppercase IDs
    /// `EST`, `MST`, and `HST` use fixed offsets `-05:00`, `-07:00`, and `-10:00`, respectively.
    /// Full IANA region names preserve historical clock transitions. An explicit offset or timezone
    /// in a partition value takes precedence. This option applies to partition pruning in full and
    /// incremental scans and to returned parsed partition values in full scans. It does not affect
    /// `TIMESTAMP_NTZ`.
    ///
    /// For example, if a `TIMESTAMP` partition column `ts` has
    /// `add.partitionValues["ts"] = "2024-01-15 12:30:45"`, setting `timestamp_timezone` to
    /// `"America/Los_Angeles"` (UTC-08:00 on that date) interprets it as `2024-01-15T20:30:45Z`.
    ///
    /// Note: The [Delta protocol] requires interpreting offset-less timestamps in the writer's
    /// timezone, but does not record that timezone. As a result, the timezone can only be supplied
    /// by the connector, and Kernel cannot verify that it matches the writer's timezone.
    ///
    /// For full scans, Kernel does not yet support setting a timezone for row transforms on tables
    /// with `TIMESTAMP` partition columns, so this option omits them as if
    /// [`ScanBuilder::without_row_transforms`] were set on those tables.
    ///
    /// Without this option, Kernel interprets offset-less timestamps as UTC. Invalid timezones
    /// cause errors only when Kernel evaluates an expression with the timezone, not when this
    /// option is set or the scan is built.
    ///
    /// [Delta protocol]:
    /// https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization
    // TODO(#3609): Row transforms always parse `addFile.partitionValues` instead of using
    // compatible `partitionValues_parsed` from checkpoints and are not timezone-aware.
    // Support using those parsed values and enable timezone support.
    pub fn with_timestamp_timezone(mut self, timestamp_timezone: impl Into<String>) -> Self {
        self.timestamp_timezone = Some(timestamp_timezone.into());
        self
    }
}

/// Builder to scan a snapshot of a table.
///
/// See the [scan guide] for the projection, predicate, and execution workflow.
///
/// [scan guide]: https://docs.delta.io/kernel/rust/reading/building_a_scan.html
pub struct ScanBuilder {
    snapshot: SnapshotRef,
    logical_read_schema: Option<SchemaRef>,
    predicate: Option<PredicateRef>,
    stats: StatsOptions,
    correlation_id: Option<Arc<str>>,
    without_row_transforms: bool,
    partition_values_options: PartitionValuesOptions,
    cancellation_token: Option<CancellationTokenRef>,
}

impl std::fmt::Debug for ScanBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> KernelResult<(), std::fmt::Error> {
        f.debug_struct("ScanBuilder")
            .field("logical_read_schema", &self.logical_read_schema)
            .field("predicate", &self.predicate)
            .field("stats", &self.stats)
            .field("correlation_id", &self.correlation_id)
            .field("without_row_transforms", &self.without_row_transforms)
            .field("partition_values_options", &self.partition_values_options)
            .finish()
    }
}

impl ScanBuilder {
    /// Create a new [`ScanBuilder`] instance.
    pub fn new(snapshot: impl Into<SnapshotRef>) -> Self {
        Self {
            snapshot: snapshot.into(),
            logical_read_schema: None,
            predicate: None,
            stats: StatsOptions::default(),
            correlation_id: None,
            without_row_transforms: false,
            partition_values_options: PartitionValuesOptions::default(),
            cancellation_token: None,
        }
    }

    /// Provide [`Schema`] for columns to select from the [`Snapshot`].
    ///
    /// A table with columns `[a, b, c]` could have a scan which reads only the first
    /// two columns by using the schema `[a, b]`.
    ///
    /// [`Schema`]: crate::schema::Schema
    /// [`Snapshot`]: crate::snapshot::Snapshot
    pub fn with_schema(mut self, logical_read_schema: SchemaRef) -> Self {
        self.logical_read_schema = Some(logical_read_schema);
        self
    }

    /// Optionally provide a [`SchemaRef`] for columns to select from the [`Snapshot`]. See
    /// [`ScanBuilder::with_schema`] for details. If `schema_opt` is `None` this is a no-op.
    ///
    /// [`Snapshot`]: crate::Snapshot
    pub fn with_schema_opt(self, schema_opt: Option<SchemaRef>) -> Self {
        self.fold_with(schema_opt, ScanBuilder::with_schema)
    }

    /// Optionally provide an expression to filter rows. For example, using the predicate `x <
    /// 4` to return a subset of the rows in the scan which satisfy the filter. If `predicate_opt`
    /// is `None`, this is a no-op.
    ///
    /// NOTE: The filtering is best-effort and can produce false positives (rows that should
    /// have been filtered out but were kept).
    ///
    /// NOTE: Predicates referencing metadata columns the caller added to the projection via
    /// [`StructType::add_metadata_column`] (row indexes, row ids, row commit versions, file paths)
    /// are not supported and will error at build time.
    ///
    /// A predicate alone enables internal data skipping; kernel does not surface stats
    /// to the engine by default. Use [`with_stats`](Self::with_stats) if the engine
    /// also wants stats in the scan metadata output.
    ///
    /// String comparisons use UTF-8 binary semantics, including on columns with `__COLLATIONS`.
    /// Kernel's own pruning ignores `statsWithCollation`. For a collation-aware comparison, the
    /// connector must either pass an opaque predicate, which can skip files using the bounds
    /// requested with [`StatsOptions::with_collation_stats`], or derive a conservative predicate
    /// whose TRUE rows include every match of the original filter. It must apply the original
    /// filter after reading. Unsupported comparisons must not discard rows through Kernel or
    /// underlying-reader pushdown.
    ///
    /// [`StructType::add_metadata_column`]: crate::schema::StructType::add_metadata_column
    pub fn with_predicate(mut self, predicate: impl Into<Option<PredicateRef>>) -> Self {
        self.predicate = predicate.into();
        self
    }

    /// Configure stats output for the scan. See [`StatsOptions`].
    ///
    /// Defaults to [`StatsOptions::default`] (JSON only). Engines that consume
    /// `stats_parsed` directly should pass [`StatsOptions::all_struct`] so compatible
    /// checkpoints omit JSON stats and skip `ToJson` synthesis.
    pub fn with_stats(mut self, stats: StatsOptions) -> Self {
        self.stats = stats;
        self
    }

    /// Returns the logical and physical schemas for structured statistics emitted by this scan.
    ///
    /// The result reflects the current [`StatsOptions`]. It is `None` when structured statistics
    /// are disabled or no data columns are selected. Predicate-only statistics used internally
    /// for data skipping are not included. Clustering columns are included only when selected by
    /// the table's stats configuration or passed as extra-indexed columns.
    ///
    /// # Errors
    ///
    /// Extra-indexed columns that cannot be resolved are omitted with a warning. Returns an error
    /// when a column requested through [`StatsOptions::struct_columns`] cannot be resolved, or when
    /// the selected fields cannot form a valid statistics schema.
    pub fn stats_output_schemas(&self) -> Result<Option<StatsOutputSchemas>> {
        build_stats_output_schemas(self.snapshot.table_configuration(), &self.stats)
    }

    /// Attach an opaque, caller-supplied correlation id for joining this scan's metric events to
    /// the caller's own request or operation id. An empty id is treated as unset. When unset,
    /// behavior is unchanged.
    ///
    /// Note: like `operation_id`, the correlation id does not currently survive the
    /// [`Scan::parallel_scan_metadata`] serialization boundary. A [`ParallelState`] reconstructed
    /// from serialized bytes on a remote worker carries no correlation id (tracked in #2736).
    ///
    /// [`ParallelState`]: crate::scan::ParallelState
    pub fn with_correlation_id(mut self, correlation_id: impl Into<Arc<str>>) -> Self {
        self.correlation_id = Some(correlation_id.into()).filter(|id| !id.is_empty());
        self
    }

    /// Declare that the engine will reconstruct logical rows itself and will not consume
    /// [`ScanMetadata::scan_file_transforms`].
    ///
    /// The kernel then skips building the per-file transform expressions and the per-row
    /// partition-value parse done only to build them. The returned `scan_file_transforms` is left
    /// empty (each row's transform is `None`); use [`Scan::scan_metadata`] for listing.
    ///
    /// With this set the engine must itself apply every physical-to-logical fixup the transform
    /// would normally perform: partition column injection, column-mapping renames, generated Row
    /// IDs, and generated Row Commit Versions. Deletion vectors are unaffected: they are delivered
    /// per file in the scan metadata regardless. [`Scan::execute`] returns an error.
    pub fn without_row_transforms(mut self) -> Self {
        self.without_row_transforms = true;
        self
    }

    /// Configure partition value output for the scan. See [`PartitionValuesOptions`].
    ///
    /// Defaults to [`PartitionValuesOptions::default`] (string map only).
    ///
    /// If `with_struct` is requested for a partitioned table, `scan_files` includes
    /// `partitionValues_parsed` as a top-level sibling of `fileConstantValues`. The raw
    /// `fileConstantValues.partitionValues` map remains present. See
    /// [`PartitionValuesOptions::with_struct`] for other output details.
    pub fn with_partition_values(
        mut self,
        partition_values_options: PartitionValuesOptions,
    ) -> Self {
        self.partition_values_options = partition_values_options;
        self
    }

    /// Provide a [`CancellationToken`] so a cancelled request can stop an in-flight
    /// [`scan_metadata`](Scan::scan_metadata) log replay instead of running to completion.
    ///
    /// Cancellation is cooperative: Kernel forwards the token (if any) to cancellation-aware
    /// [`Engine`] operations, which own cancellation for their I/O and iterators. Work that
    /// completes concurrently with cancellation may still succeed. Passing `None` leaves I/O
    /// cancellation to the engine's handlers and disables scan-local checks on cached metadata.
    ///
    /// [`CancellationToken`]: crate::CancellationToken
    /// [`KernelError::Cancelled`]: crate::KernelError::Cancelled
    pub fn with_cancellation_token(
        mut self,
        token: impl Into<Option<CancellationTokenRef>>,
    ) -> Self {
        self.cancellation_token = token.into();
        self
    }

    /// Build the [`Scan`].
    ///
    /// This does not scan the table at this point, but does do some work to ensure that the
    /// provided schema make sense, and to prepare some metadata that the scan will need.  The
    /// [`Scan`] type itself can be used to fetch the files and associated metadata required to
    /// perform actual data reads.
    #[tracing::instrument(name = "scan_builder.build", skip_all, fields(enable_call_frame), err)]
    pub fn build(self) -> Result<Scan> {
        // Predicates may reference columns outside self.logical_read_schema, so resolve against the
        // full table schema
        let table_schema = self.snapshot.schema();
        // CREATE TABLE accepts an empty schema, but scans require columns to derive row counts.
        if table_schema.num_fields() == 0 {
            let source = KernelError::generic(
                "Cannot scan Delta table with empty schema; use ALTER TABLE ADD COLUMN \
                 to add at least one column before scanning",
            );
            return Err(Error::Delta(DeltaError::read_table_without_columns(
                self.snapshot.table_root(),
                Some(Box::new(source)),
            )));
        }

        // if no schema is provided, use snapshot's entire schema (e.g. SELECT *)
        let logical_read_schema = self
            .logical_read_schema
            .unwrap_or_else(|| table_schema.clone());

        self.snapshot
            .table_configuration()
            .ensure_operation_supported(Operation::Scan)?;

        let mut state_info = StateInfo::try_new(
            logical_read_schema,
            table_schema,
            self.snapshot.table_configuration(),
            self.predicate,
            &self.stats,
            &self.partition_values_options,
            (), // No classifier, default is for scans
        )?;

        // Retain the transform spec but skip building per-file expressions, which also skips the
        // per-row partition-value parse done only to build them.
        state_info.skip_row_transforms = self.without_row_transforms
            || table_requires_timestamp_timezone_support(
                self.snapshot.table_configuration(),
                &self.partition_values_options,
            );

        let commits_since_checkpoint = self.snapshot.log_segment().commits_since_checkpoint();
        if self.snapshot.skipped_new_checkpoints() && commits_since_checkpoint > 0 {
            warn!(
                snapshot_version = self.snapshot.version(),
                checkpoint_version = ?self.snapshot.log_segment().checkpoint_version,
                commits_since_checkpoint,
                "Full scan may replay extra transaction-log commits because the snapshot was \
                 built with skip_new_checkpoints()"
            );
        }

        Ok(Scan {
            snapshot: self.snapshot,
            state_info: Arc::new(state_info),
            stats: self.stats,
            correlation_id: self.correlation_id,
            partition_values_options: self.partition_values_options,
            cancellation_token: self.cancellation_token,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum PhysicalPredicate {
    Some(PredicateRef, SchemaRef),
    StaticSkipAll,
    None,
}

impl PhysicalPredicate {
    /// If we have a predicate, verify the columns it references and apply column mapping. First,
    /// get the set of references; use that to filter the schema to only the columns of interest
    /// (and verify that all referenced columns exist); then use the resulting logical/physical
    /// mappings to rewrite the expression with physical column names.
    ///
    /// NOTE: It is possible the predicate resolves to FALSE even ignoring column references,
    /// e.g. `col > 10 AND FALSE`. Such predicates can statically skip the whole query.
    pub(crate) fn try_new(
        predicate: &Predicate,
        logical_schema: &Schema,
        column_mapping_mode: ColumnMappingMode,
    ) -> Result<PhysicalPredicate> {
        if can_statically_skip_all_files(predicate) {
            return Ok(PhysicalPredicate::StaticSkipAll);
        }
        let unresolved_references = predicate.references();
        // Group predicate references by case-folded path so that multiple references to the
        // same column with different casings (e.g., `col > 5 AND COL < 10`) all resolve
        // correctly instead of one being silently dropped.
        let mut folded_references: HashMap<Vec<String>, Vec<&ColumnName>> = HashMap::new();
        for r in &unresolved_references {
            let folded: Vec<String> = r.iter().map(|s| s.to_lowercase()).collect();
            folded_references.entry(folded).or_default().push(r);
        }
        let mut get_referenced_fields = GetReferencedFields {
            unresolved_references,
            folded_references,
            column_mappings: HashMap::new(),
            logical_path: vec![],
            folded_logical_path: vec![],
            physical_path: vec![],
            column_mapping_mode,
        };
        let schema_opt = get_referenced_fields.transform_struct(logical_schema);
        let mut unresolved = get_referenced_fields.unresolved_references.into_iter();
        if let Some(unresolved) = unresolved.next() {
            // Schema traversal failed to resolve at least one column referenced by the predicate.
            //
            // NOTE: It's a pretty serious engine bug if we got this far with a query whose WHERE
            // clause has invalid column references. Data skipping is best-effort and the predicate
            // anyway needs to be evaluated against every row of data -- which is impossible if the
            // columns are missing/invalid. Just blow up instead of trying to handle it gracefully.
            let source = KernelError::missing_column(format!(
                "Predicate references unknown column: {unresolved}"
            ));
            return Err(column_lookup_error(
                source,
                logical_schema,
                unresolved,
                true,
            ));
        }
        let Some(schema) = schema_opt else {
            // The predicate doesn't statically skip all files, and it doesn't reference any columns
            // that could dynamically change its behavior, so it's useless for data skipping.
            return Ok(PhysicalPredicate::None);
        };
        let mut apply_mappings = ApplyColumnMappings {
            column_mappings: get_referenced_fields.column_mappings,
        };
        if let Some(predicate) = apply_mappings.transform_pred(predicate) {
            Ok(PhysicalPredicate::Some(
                Arc::new(predicate.into_owned()),
                Arc::new(schema.into_owned()),
            ))
        } else {
            Ok(PhysicalPredicate::None)
        }
    }
}

// Evaluates a static data skipping predicate, ignoring any column references, and returns true if
// the predicate allows to statically skip all files. Since this is direct evaluation (not an
// expression rewrite), we use a `DefaultKernelPredicateEvaluator` with an empty column resolver.
fn can_statically_skip_all_files(predicate: &Predicate) -> bool {
    let evaluator = DefaultKernelPredicateEvaluator::from(EmptyColumnResolver);
    evaluator.eval_sql_where(predicate) == Some(false)
}

// Build the stats read schema filtering the table schema to keep only skipping-eligible
// leaf fields that the skipping expression actually references. Also extract physical name
// mappings so we can access the correct physical stats column for each logical column.
struct GetReferencedFields<'a> {
    unresolved_references: HashSet<&'a ColumnName>,
    /// Case-folded (lowercased) column path -> all predicate column names that fold to it,
    /// for O(1) case-insensitive matching. Grouped as a `Vec` so that multiple references to
    /// the same column with different casings all resolve correctly.
    folded_references: HashMap<Vec<String>, Vec<&'a ColumnName>>,
    column_mappings: HashMap<ColumnName, ColumnName>,
    logical_path: Vec<String>,
    /// Case-folded version of `logical_path`, maintained incrementally via push/pop to avoid
    /// re-folding the entire path at every leaf field.
    folded_logical_path: Vec<String>,
    physical_path: Vec<String>,
    column_mapping_mode: ColumnMappingMode,
}
impl<'a> SchemaTransform<'a> for GetReferencedFields<'a> {
    transform_output_type!(|'a, T| Option<Cow<'a, T>>);

    // Capture the path mapping for this leaf field
    fn transform_primitive(&mut self, ptype: &'a PrimitiveType) -> Option<Cow<'a, PrimitiveType>> {
        // Record the physical name mappings for all referenced leaf columns. Delta column names
        // are case-insensitive, so we probe the case-folded lookup map for O(1) matching.
        let pred_cols = self
            .folded_references
            .remove(self.folded_logical_path.as_slice())?;
        let physical = ColumnName::new(&self.physical_path);
        for pred_col in pred_cols {
            self.unresolved_references.remove(pred_col);
            // Use the predicate's column name as key so ApplyColumnMappings can look it up
            // by the exact name used in the predicate expression.
            self.column_mappings
                .insert(pred_col.clone(), physical.clone());
        }
        Some(Cow::Borrowed(ptype))
    }

    // array and map fields are not eligible for data skipping, so filter them out.
    fn transform_array(&mut self, _: &'a ArrayType) -> Option<Cow<'a, ArrayType>> {
        None
    }
    fn transform_map(&mut self, _: &'a MapType) -> Option<Cow<'a, MapType>> {
        None
    }

    fn transform_struct_field(&mut self, field: &'a StructField) -> Option<Cow<'a, StructField>> {
        let physical_name = field.physical_name(self.column_mapping_mode);
        self.logical_path.push(field.name.clone());
        self.folded_logical_path.push(field.name.to_lowercase());
        self.physical_path.push(physical_name.to_string());
        let field = self.recurse_into_struct_field(field);
        self.logical_path.pop();
        self.folded_logical_path.pop();
        self.physical_path.pop();
        Some(Cow::Owned(field?.with_name(physical_name)))
    }
}

/// Prefixes all column references in a predicate with a fixed path. The checkpoint path prefixes
/// stat expressions that already carry their `stats_parsed.*` root (e.g. `stats_parsed.minValues.x
/// > 100`) with `add`, yielding `add.stats_parsed.minValues.x > 100`.
struct PrefixColumns {
    prefix: ColumnName,
}

impl<'a> ExpressionTransform<'a> for PrefixColumns {
    transform_output_type!(|'a, T| Cow<'a, T>);

    fn transform_expr_column(&mut self, name: &'a ColumnName) -> Cow<'a, ColumnName> {
        Cow::Owned(self.prefix.join(name))
    }
}

struct ApplyColumnMappings {
    column_mappings: HashMap<ColumnName, ColumnName>,
}
impl<'a> ExpressionTransform<'a> for ApplyColumnMappings {
    transform_output_type!(|'a, T| Option<Cow<'a, T>>);

    // NOTE: We already verified all column references. But if the map probe ever did fail, the
    // transform would just delete any expression(s) that reference the invalid column.
    fn transform_expr_column(&mut self, name: &'a ColumnName) -> Option<Cow<'a, ColumnName>> {
        self.column_mappings
            .get(name)
            .map(|physical_name| Cow::Owned(physical_name.clone()))
    }
}

static RESTORED_ADD_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "add": {
        not_null "path": STRING,
        not_null "partitionValues": { STRING => nullable STRING },
        not_null "size": LONG,
        nullable "modificationTime": LONG,
        nullable "dataChange": BOOLEAN,
        nullable "stats": STRING,
        nullable "tags": { STRING => nullable STRING },
        nullable "deletionVector": (DeletionVectorDescriptor::to_schema()),
        nullable BASE_ROW_ID_NAME: LONG,
        nullable DEFAULT_ROW_COMMIT_VERSION_NAME: LONG,
        nullable CLUSTERING_PROVIDER_NAME: STRING,
    },
};

pub(crate) fn restored_add_schema() -> &'static SchemaRef {
    &RESTORED_ADD_SCHEMA
}

/// utility method making it easy to get a transform for a particular row. If the requested row is
/// outside the range of the passed slice returns `None`, otherwise returns the element at the index
/// of the specified row
pub fn get_transform_for_row(
    row: usize,
    transforms: &[Option<ExpressionRef>],
) -> Option<ExpressionRef> {
    transforms.get(row).cloned().flatten()
}

/// [`ScanMetadata`] contains a batch of [`FilteredEngineData`] specifying data files to be scanned,
/// the transforms (one per scan file) that must be applied to the data read from those files, and
/// the source of the batch's parsed partition values (see [`Self::partition_values_source`]).
pub struct ScanMetadata {
    /// Filtered engine data with one row per file to scan (and only selected rows should be
    /// scanned)
    pub scan_files: FilteredEngineData,

    /// Row-level transformations to apply to data read from files.
    ///
    /// Each entry in this vector corresponds to a row in the `scan_files` data. The entry is an
    /// optional expression that must be applied to convert the file's data into the logical schema
    /// expected by the scan:
    ///
    /// - `Some(expr)`: Apply this expression to transform the data to match
    ///   [`Scan::logical_schema()`].
    /// - `None`: No transformation is needed; the data is already in the correct logical form.
    ///
    /// If row transforms were disabled through [`ScanBuilder::without_row_transforms`] or
    /// [`PartitionValuesOptions::with_timestamp_timezone`] on a table with `TIMESTAMP` partition
    /// columns, this vector is empty and the connector must reconstruct logical rows itself.
    /// Otherwise, an absent transform means the data is already in the correct logical form.
    ///
    /// Note: This vector can be indexed by row number, as rows masked by the selection vector will
    /// have corresponding entries that will be `None`.
    pub scan_file_transforms: Vec<Option<ExpressionRef>>,

    /// Set by log replay from the evaluator that produced `scan_files`. See
    /// [`Self::partition_values_source`].
    partition_values_source: Option<ParsedColumnSource>,
}

impl ScanMetadata {
    /// Where this batch's `partitionValues_parsed` column came from, or `None` when the batch has
    /// no such column.
    ///
    /// On partitioned tables, Kernel emits the column when [`PartitionValuesOptions::with_struct`]
    /// is set, or when the scan predicate references a partition column and stats are not skipped.
    /// A batch never mixes sources: checkpoint batches report `Checkpoint` when the checkpoint has
    /// a compatible native `partitionValues_parsed` column, and `Derived` otherwise; commit
    /// batches always report `Derived`. `parallel_scan_metadata` always reports `Derived`.
    /// `Scan::scan_metadata_from` reports `Derived` for the cached rows and later commits; when the
    /// checkpoint is newer than `existing_version`, it falls back to a full scan that follows the
    /// rules above.
    ///
    /// The emitted field set and its source depend on this scan's configuration: a predicate-only
    /// scan can report `Checkpoint` for a file that a `with_struct` scan reports as `Derived`.
    /// [`ParsedColumnSource::Checkpoint`] values are fixed instants;
    /// [`ParsedColumnSource::Derived`] values of offset-less `TIMESTAMP` strings depend on
    /// [`PartitionValuesOptions::with_timestamp_timezone`]. A connector that caches values across
    /// timezones can reuse a cached `Checkpoint` value only when the current batch also reports
    /// `Checkpoint` for the same emitted field set.
    pub fn partition_values_source(&self) -> Option<ParsedColumnSource> {
        self.partition_values_source
    }

    fn try_new(
        data: Box<dyn EngineData>,
        selection_vector: Vec<bool>,
        scan_file_transforms: Vec<Option<ExpressionRef>>,
        partition_values_source: Option<ParsedColumnSource>,
    ) -> KernelResult<Self> {
        Ok(Self {
            scan_files: FilteredEngineData::try_new(data, selection_vector)?,
            scan_file_transforms,
            partition_values_source,
        })
    }
}

impl HasSelectionVector for ScanMetadata {
    fn has_selected_rows(&self) -> bool {
        self.scan_files.selection_vector().contains(&true)
    }
}

/// The result of building a scan over a table. This can be used to get the actual data from
/// scanning the table.
///
/// See the [scan guide] for choosing between the execution APIs.
///
/// [scan guide]: https://docs.delta.io/kernel/rust/reading/building_a_scan.html
pub struct Scan {
    snapshot: SnapshotRef,
    state_info: Arc<StateInfo>,
    stats: StatsOptions,
    correlation_id: Option<Arc<str>>,
    partition_values_options: PartitionValuesOptions,
    /// Scan-local token for cached metadata checks and I/O; `None` retains engine I/O
    /// cancellation.
    cancellation_token: Option<CancellationTokenRef>,
}

/// Builds the consumer-visible stats schemas without predicate-only fields.
pub(crate) fn build_stats_output_schemas(
    table_configuration: &TableConfiguration,
    stats: &StatsOptions,
) -> Result<Option<StatsOutputSchemas>> {
    let schemas = match &stats.struct_stats {
        StructStats::None => None,
        StructStats::AllIndexed { extra_indexed } => table_configuration
            .build_indexed_stats_output_schemas(
                extra_indexed,
                stats.variant_min_max,
                #[cfg(feature = "geo-type-in-dev")]
                stats.geometry_min_max,
            )?,
        StructStats::Columns { requested } => table_configuration
            .build_selected_stats_output_schemas(
                requested,
                stats.variant_min_max,
                #[cfg(feature = "geo-type-in-dev")]
                stats.geometry_min_max,
            )?,
    };
    let Some(mut schemas) = schemas else {
        return Ok(None);
    };
    // Declarative metadata plans cannot return collation bounds in `StatsOptions::all()` mode, so
    // that mode leaves them out of `stats_parsed`. The mode will be removed, so it is not worth
    // supporting: <https://github.com/delta-io/delta-kernel-rs/issues/3535>.
    if !stats.synthesize_json {
        schemas =
            table_configuration.add_collation_stats_output(schemas, &stats.collation_stats)?;
    }
    Ok(Some(schemas))
}

impl std::fmt::Debug for Scan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> KernelResult<(), std::fmt::Error> {
        f.debug_struct("Scan")
            .field("schema", &self.state_info.logical_schema)
            .field("predicate", &self.state_info.physical_predicate)
            .field("stats", &self.stats)
            .field("correlation_id", &self.correlation_id)
            .finish()
    }
}

impl Scan {
    /// Whether stats reading is entirely skipped, disabling internal data skipping.
    fn skip_stats(&self) -> bool {
        !self.stats.synthesize_json && matches!(self.stats.struct_stats, StructStats::None)
    }

    fn checkpoint_read_options(&self) -> (SchemaRef, CheckpointReadOptions<'_>) {
        let skip_stats = self.skip_stats();
        // The read schema is the typed shape this scan can consume, not evidence that the
        // checkpoint contains `stats_parsed`. Checkpoint discovery validates availability and
        // restores `add.stats` before opening the reader when the structured field is incompatible.
        let can_replace_json_with_structured_stats =
            !self.stats.synthesize_json && self.state_info.physical_stats_read_schema().is_some();
        let checkpoint_schema = if skip_stats || can_replace_json_with_structured_stats {
            CHECKPOINT_READ_SCHEMA_NO_JSON_STATS.clone()
        } else {
            CHECKPOINT_READ_SCHEMA.clone()
        };

        let meta_predicate = if skip_stats {
            None
        } else {
            self.build_actions_meta_predicate()
        };
        // Discovery uses this schema to augment the checkpoint projection, so `none()` must
        // suppress it as well as the initial JSON stats field.
        let physical_stats_read_schema = if skip_stats {
            None
        } else {
            self.state_info
                .physical_stats_read_schema()
                .map(AsRef::as_ref)
        };
        let options = CheckpointReadOptions {
            meta_predicate,
            stats_schema: physical_stats_read_schema,
            partition_schema: self.state_info.physical_partition_schema.as_deref(),
        };
        (checkpoint_schema, options)
    }

    /// Build the read-options bundle passed to [`ScanLogReplayProcessor`].
    fn stats_options(&self) -> log_replay::ScanStatsOptions {
        log_replay::ScanStatsOptions {
            skip_stats: self.skip_stats(),
            synthesize_json: self.stats.synthesize_json,
        }
    }

    /// Build the partition-value read options passed to [`ScanLogReplayProcessor`].
    fn partition_values_options(&self) -> log_replay::ScanPartitionValuesOptions {
        log_replay::ScanPartitionValuesOptions {
            parsed_struct: self.partition_values_options.parsed_struct,
            timestamp_timezone: self.partition_values_options.timestamp_timezone.clone(),
        }
    }

    /// The table's root URL. Any relative paths returned from `scan_data` (or in a callback from
    /// [`ScanMetadata::visit_scan_files`]) must be resolved against this root to get the actual
    /// path to the file.
    ///
    /// [`ScanMetadata::visit_scan_files`]: crate::scan::ScanMetadata::visit_scan_files
    // NOTE: this is obviously included in the snapshot, just re-exposed here for convenience.
    pub fn table_root(&self) -> &Url {
        self.snapshot.table_root()
    }

    /// Get a shared reference to the [`Snapshot`] of this scan.
    ///
    /// [`Snapshot`]: crate::Snapshot
    pub fn snapshot(&self) -> &SnapshotRef {
        &self.snapshot
    }

    /// Get a shared reference to the logical [`Schema`] of the scan (i.e. the output schema of the
    /// scan). Note that the logical schema can differ from the physical schema due to e.g.
    /// partition columns which are present in the logical schema but not in the physical schema.
    ///
    /// [`Schema`]: crate::schema::Schema
    pub fn logical_schema(&self) -> &SchemaRef {
        &self.state_info.logical_schema
    }

    /// Get a shared reference to the physical [`Schema`] of the scan. This represents the schema
    /// of the underlying data files which must be read from storage.
    ///
    /// [`Schema`]: crate::schema::Schema
    pub fn physical_schema(&self) -> &SchemaRef {
        &self.state_info.physical_schema
    }

    /// Get the predicate [`PredicateRef`] of the scan.
    pub fn physical_predicate(&self) -> Option<PredicateRef> {
        if let PhysicalPredicate::Some(ref predicate, _) = self.state_info.physical_predicate {
            Some(predicate.clone())
        } else {
            None
        }
    }

    /// Get an iterator of [`ScanMetadata`]s that should be used to facilitate a scan. This handles
    /// log-replay, reconciling Add and Remove actions, and applying data skipping (if possible).
    ///
    /// Reports metrics: [`MetricEvent::ScanMetadataCompleted`] when the returned iterator is
    /// fully exhausted.
    ///
    /// [`MetricEvent::ScanMetadataCompleted`]: crate::metrics::MetricEvent::ScanMetadataCompleted
    ///
    /// Each item in the returned iterator is a struct of:
    /// - `Box<dyn EngineData>`: Data in engine format, where each row represents a file to be
    ///   scanned. The schema for each row can be obtained by calling [`scan_row_schema`].
    /// - `Vec<bool>`: A selection vector. If a row is at index `i` and this vector is `false` at
    ///   index `i`, then that row should *not* be processed (i.e. it is filtered out). If the
    ///   vector is `true` at index `i` the row *should* be processed. If the selection vector is
    ///   *shorter* than the number of rows returned, missing elements are considered `true`, i.e.
    ///   included in the query. NB: If you are using the default engine and plan to call arrow's
    ///   `filter_record_batch`, you _need_ to extend this vector to the full length of the batch or
    ///   arrow will drop the extra rows.
    /// - `Vec<Option<Expression>>`: Transformation expressions that need to be applied. For each
    ///   row at index `i` in the above data, if an expression exists at index `i` in the `Vec`, the
    ///   associated expression _must_ be applied to the data read from the file specified by the
    ///   row. The resultant schema for this expression is guaranteed to be
    ///   [`Self::logical_schema()`]. Some entries in this `Vec` may be `None`, and the whole `Vec`
    ///   may be empty. See [`ScanMetadata::scan_file_transforms`] for details of these cases.
    pub fn scan_metadata(
        &self,
        engine: &dyn Engine,
    ) -> Result<impl ResultIterator<ScanMetadata> + use<>> {
        self.with_cancellable_engine(engine, |engine| self.scan_metadata_with_engine(engine))
    }

    fn scan_metadata_with_engine(
        &self,
        engine: &dyn Engine,
    ) -> Result<impl ResultIterator<ScanMetadata> + use<>> {
        let actions_with_checkpoint_info = self.replay_for_scan_metadata(engine)?;
        self.scan_metadata_inner(engine, actions_with_checkpoint_info)
    }

    /// Get an updated iterator of [`ScanMetadata`]s based on an existing iterator of
    /// [`EngineData`]s.
    ///
    /// The existing iterator is assumed to contain data from a previous call to `scan_metadata`.
    /// Engines may decide to cache the results of `scan_metadata` to avoid additional IO operations
    /// required to replay the log.
    ///
    /// As such the new scan's predicate must "contain" the previous scan's predicate. That is, the
    /// new scan's predicate MUST skip all files the previous scan's predicate skipped. The new
    /// scan's predicate is also allowed to skip files the previous predicate kept. For example,
    /// if the previous scan predicate was
    /// ```sql
    /// WHERE a < 42 AND b = 10
    /// ```
    /// then it is legal for the new scan to use predicates such as the following:
    /// ```sql
    /// WHERE a = 30 AND b = 10
    /// WHERE a < 10 AND b = 10
    /// WHERE a < 42 AND b = 10 AND c = 20
    /// ```
    /// but it is NOT legal for the new scan to use predicates like these:
    /// ```sql
    /// WHERE a < 42
    /// WHERE a = 50 AND b = 10
    /// WHERE a < 42 AND b <= 10
    /// WHERE a < 42 OR b = 10
    /// ```
    ///
    /// <div class="warning">
    ///
    /// The current implementation does not yet validate the existing
    /// predicate against the current predicate. Until this is implemented,
    /// the caller must ensure that the existing predicate is compatible with
    /// the current predicate.
    ///
    /// </div>
    ///
    /// # Parameters
    ///
    /// * `existing_version` - Table version the provided data was read from.
    /// * `existing_data` - Existing processed scan metadata with all selection vectors applied.
    /// * `existing_predicate` - The predicate used by the previous scan.
    ///
    /// # Errors
    ///
    /// Returns an error if [`PartitionValuesOptions::with_timestamp_timezone`] was set on a table
    /// with `TIMESTAMP` partition columns,
    /// if `existing_version` exceeds the snapshot version, or if scan metadata cannot be
    /// restored or read.
    /// Advancing cached metadata requires original commits after `existing_version`, or returns
    /// [`KernelError::OriginalCommitsUnavailable`]. If a newer checkpoint prevents reuse, the
    /// existing metadata is discarded and a full scan is performed instead.
    #[allow(unused)]
    #[internal_api]
    pub(crate) fn scan_metadata_from(
        &self,
        engine: &dyn Engine,
        existing_version: Version,
        existing_data: impl IntoIterator<Item = Box<dyn EngineData>, IntoIter: Send + 'static>,
        existing_predicate: Option<PredicateRef>,
    ) -> Result<Box<dyn ResultIterator<ScanMetadata>>> {
        self.with_cancellable_engine(engine, |engine| {
            self.scan_metadata_from_with_engine(
                engine,
                existing_version,
                existing_data,
                existing_predicate,
            )
        })
    }

    fn scan_metadata_from_with_engine(
        &self,
        engine: &dyn Engine,
        existing_version: Version,
        existing_data: impl IntoIterator<Item = Box<dyn EngineData>, IntoIter: Send + 'static>,
        _existing_predicate: Option<PredicateRef>,
    ) -> Result<Box<dyn ResultIterator<ScanMetadata>>> {
        // TODO(#3609): scan_metadata_from does not reuse existing partitionValues_parsed
        // from compatible checkpoints. Support reusing those values and enable connector-supplied
        // timezone support.
        require!(
            !table_requires_timestamp_timezone_support(
                self.snapshot.table_configuration(),
                &self.partition_values_options,
            ),
            Error::Kernel(KernelError::unsupported(
                "Kernel does not yet support with_timestamp_timezone in scan_metadata_from on \
                 tables with TIMESTAMP partition columns; use scan_metadata instead"
            ))
        );
        // TODO(#966): validate that the current predicate is compatible with the hint predicate.
        let existing_data = existing_data.into_iter();
        // Cached metadata bypasses engine handlers, so kernel must poll cancellation while
        // consuming it.
        let existing_data =
            CancellableIterator::new(existing_data.map(Ok), self.cancellation_token.clone());

        if existing_version > self.snapshot.version() {
            return Err(Error::Kernel(KernelError::Generic(format!(
                "existing_version {} is greater than current version {}",
                existing_version,
                self.snapshot.version()
            ))));
        }

        // in order to be processed by our log replay, we must re-shape the existing scan metadata
        // back into shape as we read it from the log. Since it is already reconciled data,
        // we treat it as if it originated from a checkpoint.
        // TODO(#3263): Existing data may contain `stats_parsed` and `partitionValues_parsed`;
        // provide its full schema to the evaluator.
        let transform = engine.evaluation_handler().new_expression_evaluator(
            scan_row_schema(),
            get_scan_metadata_transform_expr(),
            restored_add_schema().clone().into(),
        )?;
        let apply_transform = move |data: KernelResult<Box<dyn EngineData>>| {
            let data = data?;
            let data = transform.evaluate(data.as_ref())?;
            Ok(ActionsBatch::new(data, false))
        };

        let log_segment = self.snapshot.log_segment();

        // If the snapshot version corresponds to the hint version, we process the existing data
        // to apply file skipping and provide the required transformations.
        // Since we're only processing existing data (no checkpoint), we use the base schema
        // and no stats_parsed optimization.
        if existing_version == self.snapshot.version() {
            let actions = existing_data.map(apply_transform);
            let actions_with_checkpoint_info = ActionsWithCheckpointInfo {
                actions,
                checkpoint_info: CheckpointReadInfo {
                    has_stats_parsed: false,
                    has_partition_values_parsed: false,
                    checkpoint_read_schema: restored_add_schema().clone(),
                },
            };
            return Ok(Box::new(
                self.scan_metadata_inner(engine, actions_with_checkpoint_info)?,
            ));
        }

        // If the current log segment contains a checkpoint newer than the hint version
        // we disregard the existing data hint, and perform a full scan. The current log segment
        // only has deltas after the checkpoint, so we cannot update from prior versions.
        // TODO: we may be able to apply heuristics or other logic to try and fetch missing deltas
        // from the log.
        if matches!(log_segment.checkpoint_version, Some(v) if v > existing_version) {
            return Ok(Box::new(self.scan_metadata_with_engine(engine)?));
        }
        // Likewise for an AMT checkpoint action: commits at or below its version may no longer be
        // listed, so a hint from before it cannot be advanced commit by commit.
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(checkpoint) = self.snapshot.latest_checkpoint_action(engine)?
            && Version::try_from(checkpoint.version()).is_ok_and(|v| v > existing_version)
        {
            return Ok(Box::new(self.scan_metadata(engine)?));
        }

        log_segment.require_original_commits_after(existing_version)?;

        // create a new log segment containing only the commits added after the version hint.
        let mut ascending_commit_files = log_segment.listed.ascending_commit_files.clone();
        ascending_commit_files.retain(|f| f.version > existing_version);
        let log_segment_files = LogSegmentFiles {
            ascending_commit_files,
            latest_commit_file: log_segment.listed.latest_commit_file.clone(),
            ..Default::default()
        };
        let new_log_segment = LogSegment::try_new(
            log_segment_files,
            log_segment.log_root.clone(),
            Some(log_segment.end_version),
            None, // No checkpoint in this incremental segment
        )?;

        // For incremental reads, new_log_segment has no checkpoint but we use the
        // checkpoint schema returned by the function for consistency.
        let (checkpoint_schema, checkpoint_options) = self.checkpoint_read_options();
        let result = new_log_segment.read_actions_with_projected_checkpoint_actions(
            engine,
            COMMIT_READ_SCHEMA.clone(),
            checkpoint_schema,
            checkpoint_options,
            !self.snapshot.has_adaptive_metadata(),
        )?;
        // Only the cached suffix needs a kernel-side check. The engine owns cancellation for the
        // newly read action prefix.
        let existing_actions = existing_data.map(apply_transform);
        let actions_with_checkpoint_info = ActionsWithCheckpointInfo {
            actions: result.actions.chain(existing_actions),
            checkpoint_info: CheckpointReadInfo {
                has_stats_parsed: false,
                has_partition_values_parsed: false,
                checkpoint_read_schema: restored_add_schema().clone(),
            },
        };

        Ok(Box::new(self.scan_metadata_inner(
            engine,
            actions_with_checkpoint_info,
        )?))
    }

    fn with_cancellable_engine<T>(
        &self,
        engine: &dyn Engine,
        operation: impl FnOnce(&dyn Engine) -> T,
    ) -> T {
        let scoped_engine = self
            .cancellation_token
            .clone()
            .map(|token| CancellableEngine::new(engine, token));
        let engine = scoped_engine
            .as_ref()
            .map_or(engine, |engine| engine as &dyn Engine);
        operation(engine)
    }

    fn scan_metadata_inner<I>(
        &self,
        engine: &dyn Engine,
        actions_with_checkpoint_info: ActionsWithCheckpointInfo<I>,
    ) -> Result<impl ResultIterator<ScanMetadata> + use<I>>
    where
        I: KernelResultIterator<ActionsBatch>,
    {
        let start = Instant::now();
        let operation_id = MetricId::new();
        let is_catalog_managed = self.snapshot.table_configuration().is_catalog_managed();
        let correlation_id = self.correlation_id.clone();

        let (iter, metrics) = match self.state_info.physical_predicate {
            PhysicalPredicate::StaticSkipAll => {
                info!("Predicate statically evaluated to false; skipping all files");
                (None, Arc::new(ScanMetrics::default()))
            }
            _ => {
                let (it, m) = scan_action_iter(
                    engine,
                    actions_with_checkpoint_info.actions,
                    self.state_info.clone(),
                    actions_with_checkpoint_info.checkpoint_info,
                    self.stats_options(),
                    self.partition_values_options(),
                )?;
                (Some(it), m)
            }
        };

        let on_complete = move || {
            let event = metrics.to_event(
                operation_id,
                is_catalog_managed,
                correlation_id,
                ScanType::Full,
                start.elapsed(),
            );
            info!(%event);
            emit_scan_metadata_completed(&event);
        };
        Ok(iter.into_iter().flatten().on_complete(on_complete))
    }

    #[cfg(feature = "declarative-plans")]
    /// Builds a declarative plan that produces the scan's live `add` actions.
    ///
    /// Planning shares cached checkpoint metadata with
    /// [`crate::snapshot::SnapshotReader::get_checkpoint_info`], resolving the complete layout and
    /// leaf schema on first use or waiting for in-progress resolution. Manifest plans use the
    /// resolved sidecar list. A CRC at least as new as the checkpoint with `allFiles`, or a
    /// statically empty scan, skips checkpoint discovery. Returns `None` when no Delta metadata
    /// matches this scan.
    ///
    /// This method returns the metadata plan without executing it. A connector that consumes the
    /// resulting live `add` rows may run the plan through the generic
    /// [`PlanExecutor`](crate::plans::PlanExecutor) interface or its native query engine. The
    /// native path can keep the engine's batch representation instead of adapting it through
    /// [`EngineData`].
    ///
    /// # Errors
    ///
    /// Returns an error if [`PartitionValuesOptions::with_timestamp_timezone`] was set on a table
    /// with `TIMESTAMP` partition columns, if planning requires a
    /// [`PlanExecutor`](crate::plans::PlanExecutor) that the engine does not provide, or if log
    /// discovery, checkpoint inspection, or plan construction fails.
    #[tracing::instrument(
        name = "scan.declarative_metadata_scan_plan",
        skip_all,
        fields(enable_call_frame),
        err
    )]
    pub fn declarative_metadata_scan_plan(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Option<Plan>> {
        let start = Instant::now();
        let metadata = self.snapshot.table_configuration().metadata();
        let mut report = ScanPlanReport {
            metadata_planning: MetadataPlanningReport {
                stats: self.stats.clone(),
                partition_values: self.partition_values_options.clone(),
                read_collations: self.needs_collation_stats_schema(),
                ..Default::default()
            },
            ..ScanPlanReport::new()
        };
        report.ctx.table_id = Some(metadata.id().into());
        report.ctx.table_path = Some(self.snapshot.table_root().as_str().into());
        report.ctx.correlation_id = self.correlation_id.clone();
        let result = self.declarative_metadata_scan_plan_inner(engine, &mut report);
        report.outcome = match &result {
            Ok(Some(plan)) => {
                report.num_plan_nodes = plan.nodes.len() as u64;
                ScanPlanOutcome::Plan
            }
            Ok(None) => ScanPlanOutcome::Empty,
            Err(_) => ScanPlanOutcome::Error,
        };
        report.duration_ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        emit_scan_plan_completed(&report);
        result
    }

    #[cfg(feature = "declarative-plans")]
    fn declarative_metadata_scan_plan_inner(
        &self,
        engine: &dyn Engine,
        report: &mut ScanPlanReport,
    ) -> KernelResult<Option<Plan>> {
        // TODO(#3609): Support connector-supplied timezone in declarative metadata scans.
        require!(
            !table_requires_timestamp_timezone_support(
                self.snapshot.table_configuration(),
                &self.partition_values_options,
            ),
            KernelError::unsupported(
                "Kernel does not yet support with_timestamp_timezone in \
                 declarative_metadata_scan_plan on tables with TIMESTAMP partition columns; \
                 use scan_metadata instead"
            )
        );
        #[cfg(feature = "adaptive-metadata-in-dev")]
        self.require_no_checkpoint_action(engine, "declarative_metadata_scan_plan")?;

        // A statically-unsatisfiable predicate (e.g. `x > 10 AND FALSE`) skips the whole table.
        if self.state_info.physical_predicate == PhysicalPredicate::StaticSkipAll {
            return Ok(None);
        }

        let mut planner = scan_plan::MetadataPlanner::try_from_scan(self)?;
        report.metadata_planning = planner.report();
        let base = scan_plan::MetadataReplayBase::try_new(&self.snapshot, engine, report)?;
        let replay_base = base.kind();
        let base_version = base.version();
        let result = self.build_metadata_scan_plan_with(base, &mut planner);
        report.metadata_planning = planner.report();
        report.metadata_planning.replay_base = Some(replay_base);
        report.metadata_planning.base_version = base_version;
        result
    }

    #[cfg(feature = "declarative-plans")]
    /// Whether JSON stats synthesis requires the checkpoint's collation stats schema.
    fn needs_collation_stats_schema(&self) -> bool {
        self.stats.synthesize_json && self.snapshot.table_configuration().has_collations_feature()
    }

    // Factored out to facilitate testing
    fn replay_for_scan_metadata(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<ActionsWithCheckpointInfo<Box<dyn KernelResultIterator<ActionsBatch>>>> {
        let (checkpoint_schema, checkpoint_options) = self.checkpoint_read_options();
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(checkpoint) = self.snapshot.latest_checkpoint_action(engine)? {
            // Leaf manifests are skipped with the same predicate and stats columns that data
            // skipping prunes their files with.
            let predicate = match &self.state_info.physical_predicate {
                PhysicalPredicate::Some(predicate, _) => Some(predicate.clone()),
                PhysicalPredicate::StaticSkipAll | PhysicalPredicate::None => None,
            };
            let amt_stats_request = checkpoint_options.stats_schema.map(|schema| {
                AmtStatsRequest::new(
                    schema,
                    predicate,
                    &self.state_info.eligible_physical_stats_columns,
                )
            });
            return self
                .snapshot
                .log_segment()
                .read_actions_with_checkpoint_action(
                    engine,
                    &checkpoint,
                    self.snapshot.table_root(),
                    COMMIT_READ_SCHEMA.clone(),
                    checkpoint_schema,
                    checkpoint_options,
                    amt_stats_request,
                );
        }
        // Checkpoints already represent reconciled state, so scans project only Add actions. This
        // derives `add.path IS NOT NULL` and allows readers to skip non-Add row groups.
        self.snapshot
            .log_segment()
            .read_actions_with_projected_checkpoint_actions(
                engine,
                COMMIT_READ_SCHEMA.clone(),
                checkpoint_schema,
                checkpoint_options,
                !self.snapshot.has_adaptive_metadata(),
            )
    }

    /// Errors when the snapshot has an AMT `checkpoint` action, which `entry_point` does not yet
    /// read.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn require_no_checkpoint_action(
        &self,
        engine: &dyn Engine,
        entry_point: &str,
    ) -> KernelResult<()> {
        match self.snapshot.latest_checkpoint_action(engine)? {
            Some(checkpoint) => Err(KernelError::unsupported(format!(
                "{entry_point} does not yet read the adaptiveMetadata checkpoint action at version \
                 {}",
                checkpoint.version()
            ))),
            None => Ok(()),
        }
    }

    /// Builds a predicate for row group skipping in checkpoint and sidecar parquet files.
    ///
    /// The scan predicate is rewritten into a data-skipping form scoped under the `add` action:
    /// data-column references become `add.stats_parsed.{minValues,maxValues,nullCount}.<col>` and
    /// partition references become `add.partitionValues_parsed.<col>`, so the parquet reader's row
    /// group filter can use footer statistics to skip row groups that cannot contain matching
    /// files. See [`as_checkpoint_skipping_predicate`] for the rewrite and its data-stat IS NULL
    /// guards.
    ///
    /// Returns `None` if the scan has no predicate, if neither a data-column stats schema nor a
    /// partition schema is available, or if the predicate is a bare unsupported expression (e.g.
    /// column-column comparison). Junctions represent unsupported arms with a NULL literal,
    /// preserving three-valued logic while allowing independently decisive supported arms to
    /// prune.
    fn build_actions_meta_predicate(&self) -> Option<PredicateRef> {
        let PhysicalPredicate::Some(ref predicate, _) = self.state_info.physical_predicate else {
            return None;
        };

        // Skipping needs either data-column stats or partition values to rewrite against; a
        // partition-only predicate has no `stats_parsed` schema, a data-only predicate on an
        // unpartitioned table has no partition schema.
        if self.state_info.physical_stats_read_schema().is_none()
            && self.state_info.physical_partition_schema.is_none()
        {
            return None;
        }

        // `partitionValues_parsed` is keyed by PHYSICAL partition name, and (under column mapping)
        // the predicate also references physical columns, so partition detection reads the physical
        // partition schema rather than the logical names in table metadata.
        let mut partition_columns = HashSet::new();
        let mut floating_partition_columns = HashSet::new();
        if let Some(schema) = self.state_info.physical_partition_schema.as_ref() {
            for field in schema.fields() {
                let column = ColumnName::new([field.name()]);
                if field.data_type() == &DataType::FLOAT || field.data_type() == &DataType::DOUBLE {
                    floating_partition_columns.insert(column.clone());
                }
                partition_columns.insert(column);
            }
        }
        let skipping_pred = as_checkpoint_skipping_predicate(
            predicate,
            &partition_columns,
            &floating_partition_columns,
            &self.state_info.eligible_physical_stats_columns,
        )?;

        let mut prefixer = PrefixColumns {
            prefix: column_name!("add"),
        };
        let prefixed = prefixer.transform_pred(&skipping_pred);
        Some(Arc::new(prefixed.into_owned()))
    }

    /// Start a parallel scan metadata processing for the table.
    ///
    /// This method returns a [`SequentialScanMetadata`] iterator that processes commits and
    /// checkpoint manifests sequentially. After exhausting this iterator, call `finish()`
    /// to determine if a distributed phase is needed.
    ///
    /// Scan-local cancellation is not supported: a token supplied on the scan builder is rejected.
    /// I/O can inherit a handler-bound token, but cancellation is not coordinated across
    /// distributed phases. Use [`scan_metadata`](Self::scan_metadata) for scan-local
    /// cancellation.
    ///
    /// Returns an error if [`PartitionValuesOptions::with_timestamp_timezone`] was set on a table
    /// with `TIMESTAMP` partition columns, since parallel scan metadata does not yet support
    /// timestamp timezone.
    /// Use [`scan_metadata`](Self::scan_metadata) for scans with a timestamp timezone.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use delta_kernel::Engine;
    /// # use delta_kernel::scan::{AfterSequentialScanMetadata, ParallelScanMetadata};
    /// # use delta_kernel::Snapshot;
    /// # use url::Url;
    /// # use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
    /// # use delta_kernel::object_store::local::LocalFileSystem;
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
    /// let table_root = Url::parse("file:///path/to/table")?;
    ///
    /// // Build a snapshot
    /// let snapshot = Snapshot::builder_for(table_root.clone())
    ///     .at_version(5) // Optional: specify a time-travel version (default is latest version)
    ///     .build(engine.as_ref())?;
    /// let scan = snapshot.scan_builder().build()?;
    /// let mut sequential = scan.parallel_scan_metadata(engine.clone())?;
    ///
    /// // Process sequential phase
    /// for result in sequential.by_ref() {
    ///     let scan_metadata = result?;
    ///     // Process scan metadata...
    /// }
    ///
    /// // Check if distributed phase is needed
    /// match sequential.finish()? {
    ///     AfterSequentialScanMetadata::Done => {
    ///         // All processing complete
    ///     }
    ///     AfterSequentialScanMetadata::Parallel { state, files } => {
    ///         // Distribute files for parallel processing (e.g., one file per worker)
    ///         let state = Arc::new(*state);
    ///         for file in files {
    ///             let parallel = ParallelScanMetadata::try_new(
    ///                 engine.clone(),
    ///                 state.clone(),
    ///                 vec![file],
    ///             )?;
    ///             for result in parallel {
    ///                 let scan_metadata = result?;
    ///                 // Process scan metadata...
    ///             }
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    pub fn parallel_scan_metadata(
        &self,
        engine: Arc<dyn Engine>,
    ) -> KernelResult<SequentialScanMetadata> {
        // The scan token is not carried across distributed phases.
        if self.cancellation_token.is_some() {
            return Err(KernelError::unsupported(
                "cancellation is not supported by parallel_scan_metadata; \
                 use scan_metadata for a cancellable scan",
            ));
        }
        // TODO(#3609): Support connector-supplied timezone in parallel metadata scans.
        require!(
            !table_requires_timestamp_timezone_support(
                self.snapshot.table_configuration(),
                &self.partition_values_options,
            ),
            KernelError::unsupported(
                "Kernel does not yet support with_timestamp_timezone in parallel_scan_metadata on \
                 tables with TIMESTAMP partition columns; use scan_metadata"
            )
        );
        #[cfg(feature = "adaptive-metadata-in-dev")]
        self.require_no_checkpoint_action(engine.as_ref(), "parallel_scan_metadata")?;
        // For the sequential/parallel phase approach, we use a conservative checkpoint_info
        // since SequentialPhase reads checkpoints via CheckpointManifestReader which doesn't
        // currently support stats_parsed optimization.
        let checkpoint_read_schema = if self.skip_stats() {
            PARALLEL_CHECKPOINT_READ_SCHEMA_NO_JSON_STATS.clone()
        } else {
            PARALLEL_CHECKPOINT_READ_SCHEMA.clone()
        };
        let checkpoint_info = CheckpointReadInfo {
            has_stats_parsed: false,
            has_partition_values_parsed: false,
            checkpoint_read_schema: checkpoint_read_schema.clone(),
        };
        let processor = ScanLogReplayProcessor::new(
            engine.as_ref(),
            self.state_info.clone(),
            checkpoint_info,
            self.stats_options(),
            self.partition_values_options(),
        )?;
        let sequential = SequentialPhase::try_new(
            processor,
            self.snapshot.log_segment(),
            engine.clone(),
            checkpoint_read_schema,
            !self.snapshot.has_adaptive_metadata(),
        )?;

        Ok(SequentialScanMetadata::new(
            sequential,
            self.correlation_id.clone(),
        ))
    }

    /// Perform an "all in one" scan. This will use the provided `engine` to read and process all
    /// the data for the query. Each [`EngineData`] in the resultant iterator is a portion of the
    /// final table data. Generally connectors/engines will want to use [`Scan::scan_metadata`] so
    /// they can have more control over the execution of the scan.
    ///
    /// Returns an error if row transforms were disabled through
    /// [`ScanBuilder::without_row_transforms`] or
    /// [`PartitionValuesOptions::with_timestamp_timezone`] on a table with `TIMESTAMP` partition
    /// columns; use [`Scan::scan_metadata`] instead.
    // This calls [`Scan::scan_metadata`] to get an iterator of `ScanMetadata` actions for the scan,
    // and then uses the `engine`'s [`crate::ParquetHandler`] to read the actual table data.
    pub fn execute(
        &self,
        engine: Arc<dyn Engine>,
    ) -> Result<impl ResultIterator<Box<dyn EngineData>> + use<>> {
        if self.state_info.skip_row_transforms {
            return Err(Error::Kernel(KernelError::unsupported(
                "Scan::execute is not supported when row transforms are disabled by \
                 without_row_transforms or by with_timestamp_timezone on a table with TIMESTAMP \
                 partition columns; use scan_metadata for listing and read data with your own reader",
            )));
        }

        fn scan_metadata_callback(batches: &mut Vec<state::ScanFile>, file: state::ScanFile) {
            batches.push(file);
        }

        debug!(
            "Executing scan with logical schema {:#?} and physical schema {:#?}",
            self.state_info.logical_schema, self.state_info.physical_schema
        );

        let table_root = self.snapshot.table_root().clone();

        let scan_metadata_iter = self.scan_metadata(engine.as_ref())?;
        let scan_files_iter = scan_metadata_iter
            .map(|res| -> Result<_> {
                let scan_metadata = res?;
                let scan_files = vec![];
                Ok(scan_metadata.visit_scan_files(scan_files, scan_metadata_callback)?)
            })
            // Iterator<Result<Vec<ScanFile>>> to Iterator<Result<ScanFile>>
            .flatten_ok();

        let physical_schema = self.physical_schema().clone();
        let logical_schema = self.logical_schema().clone();
        let result = scan_files_iter
            .map(move |scan_file| -> Result<_> {
                let scan_file = scan_file?;
                let file_path = table_root.join(&scan_file.path).map_err(KernelError::from)?;
                let mut selection_vector = scan_file
                    .dv_info
                    .get_selection_vector(engine.as_ref(), &table_root)?;
                let meta = FileMeta {
                    last_modified: scan_file.modification_time,
                    size: scan_file.size.try_into().map_err(|_| {
                        KernelError::generic("Unable to convert scan file size into FileSize")
                    })?,
                    location: file_path,
                };

                // WARNING: We validated the physical predicate against a schema that includes
                // partition columns, but the read schema we use here does _NOT_ include partition
                // columns. So we cannot safely assume that all column references are valid. See
                // https://github.com/delta-io/delta-kernel-rs/issues/434 for more details.
                //
                // TODO(#860): we disable predicate pushdown until we support row indexes.
                let read_result_iter = engine.parquet_handler().read_parquet_files(
                    &[meta],
                    physical_schema.clone(),
                    None,
                )?;

                let mut read_result_iter = read_result_iter.peekable();

                // Only flag an empty iterator as a connector bug when stats are present and report
                // a positive row count. When stats are absent we cannot distinguish a legitimate
                // 0-row file from a buggy connector, so we conservatively allow it.
                let expect_data = scan_file.stats.as_ref().is_some_and(|s| s.num_records > 0);
                if expect_data && read_result_iter.peek().is_none() {
                    return Err(Error::Kernel(KernelError::internal_error(format!(
                        "ParquetHandler returned no data for file '{}'. This is likely a connector \
                         bug -- the handler's read_parquet_files must return at least one batch for \
                         each requested file that contains rows.",
                        scan_file.path
                    ))));
                }

                let engine = engine.clone(); // Arc clone
                let physical_schema_inner = physical_schema.clone();
                let logical_schema_inner = logical_schema.clone();
                Ok(read_result_iter.map(move |read_result| -> Result<_> {
                    let read_result = read_result?;
                    // transform the physical data into the correct logical form
                    let logical = state::transform_to_logical(
                        engine.as_ref(),
                        read_result,
                        &physical_schema_inner,
                        &logical_schema_inner,
                        scan_file.transform.clone(), // Arc clone
                    );
                    let len = logical.as_ref().map_or(0, |res| res.len());
                    // need to split the dv_mask. what's left in dv_mask covers this result, and rest
                    // will cover the following results. we `take()` out of `selection_vector` to avoid
                    // trying to return a captured variable. We're going to reassign `selection_vector`
                    // to `rest` in a moment anyway
                    let mut sv = selection_vector.take();
                    let rest = split_vector(sv.as_mut(), len, None);
                    let result = logical.fold_with(sv, |logical, sv| {
                        logical.and_then(|data| data.apply_selection_vector(sv))
                    });
                    selection_vector = rest;
                    result.map_err(Error::Kernel)
                }))
            })
            // Iterator<Result<Iterator<Result<Box<dyn EngineData>>>>> to Iterator<Result<Result<Box<dyn EngineData>>>>
            .flatten_ok()
            // Iterator<Result<Result<Box<dyn EngineData>>>> to Iterator<Result<Box<dyn EngineData>>>
            .map(Result::flatten);
        Ok(result)
    }
}

/// Get the base schema that scan rows (from [`Scan::scan_metadata`]) will be returned with.
///
/// This is the base shape; engines may add trailing `*_parsed` columns by opting in via
/// [`StatsOptions`] (`stats_parsed`) or [`PartitionValuesOptions`] (`partitionValues_parsed`).
///
/// It is:
/// ```ignored
/// {
///    path: string,
///    size: long,
///    modificationTime: long,
///    stats: string,
///    deletionVector: {
///      storageType: string,
///      pathOrInlineDv: string,
///      offset: int,
///      sizeInBytes: int,
///      cardinality: long,
///    },
///    fileConstantValues: {
///      partitionValues: map<string, string>,
///      tags: map<string, string>,
///      baseRowId: long,
///      defaultRowCommitVersion: long,
///      clusteringProvider: string,
///      dataChange: boolean,
///    }
/// }
/// ```
///
/// `fileConstantValues.dataChange` is the `dataChange` stored on the add action that the row was
/// replayed from. Checkpoint writers may rewrite that value, so it is not a stable per-file
/// property. Kernel write paths that consume scan rows, such as `remove_files` and
/// deletion-vector updates, ignore it and use the transaction's `data_change` instead.
pub fn scan_row_schema() -> SchemaRef {
    log_replay::SCAN_ROW_SCHEMA.clone()
}

/// Reads a deletion vector into a selection mask, where `false` marks a deleted row.
/// Rows beyond the returned mask are selected.
pub fn selection_vector(
    engine: &dyn Engine,
    descriptor: &DeletionVectorDescriptor,
    table_root: &Url,
) -> Result<Vec<bool>> {
    let storage = engine.storage_handler();
    let dv_treemap = descriptor.read(storage, table_root)?;
    Ok(deletion_treemap_to_bools(dv_treemap))
}

/// Classifies failed scan lookups without changing Kernel-only schema utilities.
/// A successful logical lookup preserves other failures, such as missing mapping annotations.
pub(crate) fn column_lookup_error(
    error: KernelError,
    schema: &StructType,
    column: &ColumnName,
    case_insensitive: bool,
) -> Error {
    if column.path().is_empty() {
        return Error::Kernel(error);
    }
    let mut current = schema;
    for (index, name) in column.path().iter().enumerate() {
        let field = if case_insensitive {
            current
                .fields()
                .find(|field| field.name().to_lowercase() == name.to_lowercase())
        } else {
            current.field(name)
        };
        let Some(field) = field else {
            return Error::Delta(DeltaError::column_not_found_in_schema(
                &column.to_string(),
                schema,
                Some(Box::new(error)),
            ));
        };
        if index + 1 == column.path().len() {
            break;
        }
        let (DataType::Struct(inner) | DataType::File(inner)) = field.data_type() else {
            let prefix = ColumnName::new(column.path()[..=index].iter().cloned());
            return Error::Delta(DeltaError::column_path_not_nested(
                &prefix.to_string(),
                field.data_type(),
                &column.to_string(),
                schema,
                Some(Box::new(error)),
            ));
        };
        current = inner;
    }
    Error::Kernel(error)
}

/// Returns [`MapToStructOptions`] with the supplied timezone, or the default (UTC) when absent.
pub(crate) fn map_to_struct_options(timestamp_timezone: Option<&str>) -> MapToStructOptions {
    MapToStructOptions::default().fold_with(
        timestamp_timezone,
        MapToStructOptions::with_timestamp_timezone,
    )
}

/// If a table has `TIMESTAMP` partition columns and the connector supplies a timezone, the read
/// path must support applying it to offset-less timestamp partition values. Unsupported paths,
/// such as parallel scans, use this check to return an error.
///
/// NOTE: This is a conservative choice. The read paths may not actually use the `TIMESTAMP`
/// partition columns, for example when they are projected out.
fn table_requires_timestamp_timezone_support(
    table_configuration: &TableConfiguration,
    partition_values: &PartitionValuesOptions,
) -> bool {
    partition_values.timestamp_timezone.is_some()
        && table_configuration
            .logical_partition_columns()
            .iter()
            .any(|name| {
                table_configuration
                    .logical_schema_ref()
                    .field(name)
                    .is_some_and(|field| field.data_type() == &DataType::TIMESTAMP)
            })
}
