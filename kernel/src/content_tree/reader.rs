//! Read-side translation for the Adaptive Metadata Tree (AMT).
//!
//! Translates the content-tree entries of an AMT root or leaf manifest into `Add` file actions --
//! the inverse of [`super::builder`]. This is the minimal read path: a root manifest's live `Data`
//! entries become `Add` actions, its live `DataManifest` entries are expanded into the `Add`
//! actions of the leaf manifests they reference (minus the leaf entries removed by the root entry's
//! manifest deletion vector), and every other root entry is dropped. A leaf manifest may contain
//! only `Data` entries and errors otherwise. JSON statistics and partition values are not yet
//! carried across (see the per-field TODOs); the entry data that flows into the action is the file
//! location, size, row-tracking numbers, deletion vector, tags, and, when the caller requests
//! them, the Delta stats as `Add.stats_parsed` (see [`StatsRead`]) and the mapped file metadata
//! fields such as `clusteringProvider` (see [`FileMetadataRead`]).
//! `modificationTime` and `dataChange` have no AMT source and are supplied by the caller via
//! [`ReadContext`].

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::slice;
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use url::Url;

use crate::actions::{ADD_NAME, ADD_SCHEMA, CheckpointAction, STATS_PARSED};
use crate::amt_path_util::{amt_location_to_add_path, amt_manifest_filemeta};
use crate::cancellation::CancellationTokenRef;
use crate::content_tree::conditions::{Check, ConditionChecker, diagnostic, diagnostic_i32};
use crate::content_tree::dv_conversion::{
    DeletionVectorLocationCheck, add_deletion_vector_expression, deletion_vector_checks,
};
use crate::content_tree::file_metadata::{CLUSTERING_PROVIDER_TYPE, FileMetadataFieldIds};
use crate::content_tree::stats::{
    file_metadata_stats_field, parsed_stats_expression, projected_stats_schema,
};
use crate::content_tree::{
    AMT_FORMAT_VERSION, COLUMN_FILES, CONTENT_STATS_FIELD_NAME, CONTENT_TYPE, ColumnFile,
    ContentTreeNodeEntry, DV_INFO, DataContentType, DataFileFormat, FILE_FORMAT,
    FILE_SIZE_IN_BYTES, FIRST_ROW_ID, FORMAT_VERSION, LOCATION, LOWER_BOUND, MANIFEST_DV,
    MANIFEST_INFO, MODIFIED_SNAPSHOT_ID, PARTITION_SPEC_ID, RECORD_COUNT, SEQUENCE_NUMBER, TAGS,
    TRACKING, TRACKING_COLUMNS, TRACKING_STATUS, TrackingInfo, TrackingStatus,
    struct_expr_from_schema,
};
use crate::engine_data::{
    EngineData, GetData, RowVisitor, StructList, TypedGetData as _, filter_by_predicate,
};
use crate::expressions::{
    ArrayData, ColumnName, Expression, ExpressionRef, ExpressionStructPatchBuilder, MapData,
    Predicate, PredicateRef, Scalar, col, column_name, expr, lit, null_lit,
};
use crate::scan::data_skipping::DataSkippingFilter;
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, CLUSTERING_PROVIDER_NAME, DATA_CHANGE_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME,
    DELETION_VECTOR_NAME, MODIFICATION_TIME_NAME, PARTITION_VALUES_NAME, PATH_NAME, SIZE_NAME,
    TAGS_NAME,
};
use crate::schema::{
    ArrayType, ColumnNamesAndTypes, DataType, MapType, MetadataColumnSpec, SchemaRef, StructField,
    StructType, ToSchema as _, lazy_schema_ref, schema_ref,
};
use crate::table_features::column_mapping_mode;
use crate::utils::require;
use crate::{
    Engine, ExpressionEvaluator, FileDataReadResultIterator, FileMeta, KernelError, KernelResult,
    KernelResultIterator, PredicateEvaluator, Result,
};

/// Reads the `Add` actions for every live data file in an AMT checkpoint's content tree.
///
/// Reads the root manifest eagerly and returns the `Add` actions of its live `Data` entries and of
/// every live leaf manifest it references. When `ctx` carries a [`SkippingPredicate`], a leaf
/// manifest whose root entry's `content_stats` rule out the predicate is not read (see
/// [`StatsRead::leaf_filter`]).
///
/// # Parameters
/// - `engine`: provides the parquet and evaluation handlers.
/// - `checkpoint`: the AMT `checkpoint` action whose content tree to read.
/// - `ctx`: the per-read values the entries cannot supply (see [`ReadContext`]).
/// - `cancellation_token`: when cancelled, stops the manifest reads with
///   [`KernelError::Cancelled`].
///
/// # Returns
/// An iterator of `Add`-action batches (schema [`ReadContext::add_schema`]) holding only live data
/// files. Every returned batch holds at least one `Add`.
///
/// # Errors
/// Returns an error if a manifest cannot be read or holds a malformed or unsupported entry. Leaf
/// manifest errors may instead surface while iterating, after which every remaining leaf batch
/// also errors.
pub(crate) fn read_add_actions_from_amt(
    engine: &dyn Engine,
    checkpoint: &CheckpointAction,
    ctx: &ReadContext,
    cancellation_token: Option<&CancellationTokenRef>,
) -> Result<Box<dyn KernelResultIterator<Box<dyn EngineData>>>> {
    let table_root = &ctx.table_root;
    let root = checkpoint.root_filemeta(table_root)?;
    let kind = ManifestKind::root(ctx.content_stats());
    let leaf_filter = ctx
        .stats
        .as_ref()
        .and_then(|stats| stats.leaf_filter(engine, kind.read_schema.clone()));
    let transform = Arc::new(EntryTransform::try_new(engine, ctx, kind)?);
    let converter =
        ManifestConverter::try_new(engine, Arc::clone(&transform), ManifestColumns::none())?;
    let leaf_refs =
        LeafRefProjection::try_new(engine, &transform.read_schema, table_root, leaf_filter)?;
    let mut root_actions = Vec::new();
    let mut leaves = Vec::new();
    let batches = engine
        .parquet_handler()
        .read_parquet_files_with_cancellation(
            slice::from_ref(&root),
            transform.read_schema.clone(),
            None,
            cancellation_token.cloned(),
        )?;
    for batch in batches {
        let batch = batch?;
        let annotated = converter.annotate(batch.as_ref())?;
        let adds = converter.convert(annotated.as_ref(), vec![])?;
        // A batch whose entries are all dropped carries no actions.
        if !adds.is_empty() {
            root_actions.push(adds);
        }
        leaves.extend(leaf_refs.leaf_refs(batch)?);
    }
    let leaf_actions = LeafToAddActions::try_new(engine, leaves, ctx, cancellation_token)?;
    Ok(Box::new(
        root_actions
            .into_iter()
            .map(Ok)
            .chain(leaf_actions.into_iter().flatten()),
    ))
}

/// Values the read path needs but cannot derive from an AMT entry, so the caller must supply them.
///
/// The context carries the table root that relative entry locations resolve against. The AMT entry
/// also lacks the data file's modification time and a `dataChange` flag, so without this context
/// the reader would have to invent both. Supplying them here keeps the function signature
/// stable once a real source (e.g. the commit timestamp) is threaded through. Which Delta stats the
/// caller reads is likewise a property of the read, not of the entry.
pub(crate) struct ReadContext {
    /// The table root URL relative manifest locations resolve against.
    pub(crate) table_root: Url,
    /// Emitted as `Add.modificationTime`.
    pub(crate) modification_time: i64,
    /// Emitted as `Add.dataChange`.
    pub(crate) data_change: bool,
    /// The Delta stats to emit as `Add.stats_parsed`, or `None` to emit no `stats_parsed`. Must
    /// be built for the checkpoint being read.
    pub(crate) stats: Option<StatsRead>,
    /// The file metadata fields to restore from `content_stats`. The caller supplies the mapping
    /// because the reader does not look up the table's configuration.
    pub(crate) file_metadata: FileMetadataRead,
}

impl ReadContext {
    /// The schema of the `Add`-action batches the read produces:
    /// [`crate::actions::LOG_ADD_SCHEMA`], with a trailing `add.stats_parsed` when [`Self::stats`]
    /// is set.
    pub(crate) fn add_schema(&self) -> SchemaRef {
        Arc::new(StructType::new_unchecked([StructField::nullable(
            ADD_NAME,
            self.action_schema(),
        )]))
    }

    /// The `add` struct of [`Self::add_schema`].
    fn action_schema(&self) -> StructType {
        let stats_parsed = self
            .stats
            .as_ref()
            .map(|stats| StructField::nullable(STATS_PARSED, stats.schema.clone()));
        StructType::new_unchecked(ADD_SCHEMA.fields().cloned().chain(stats_parsed))
    }

    /// The `content_stats` to read from the manifests, or `None` to read none: the Delta stats
    /// columns followed by the file metadata fields.
    fn content_stats(&self) -> Option<StructType> {
        let delta = self
            .stats
            .as_ref()
            .and_then(|stats| stats.content_stats.as_ref());
        let fields: Vec<StructField> = delta
            .into_iter()
            .chain([&self.file_metadata.content_stats])
            .flat_map(|stats| stats.fields().cloned())
            .collect();
        (!fields.is_empty()).then(|| StructType::new_unchecked(fields))
    }
}

/// The file metadata fields a read restores from `content_stats`.
pub(crate) struct FileMetadataRead {
    /// The `content_stats` fields holding the mapped values; empty when no field is mapped.
    content_stats: StructType,
    /// Reads `add.clusteringProvider`: a null literal when the table does not map it.
    clustering_provider: Expression,
}

impl FileMetadataRead {
    /// Plans reading the file metadata fields mapped by `ids`.
    ///
    /// # Errors
    /// Returns an `invalid_checkpoint` error if a mapped ID is not a data field ID, naming the
    /// field and the ID.
    pub(crate) fn try_new(ids: FileMetadataFieldIds) -> KernelResult<Self> {
        let clustering_field = ids
            .clustering_provider
            .map(|id| {
                file_metadata_stats_field(CLUSTERING_PROVIDER_NAME, id, &CLUSTERING_PROVIDER_TYPE)
                    .ok_or_else(|| {
                        KernelError::invalid_checkpoint(format!(
                            "fileMetadataFieldIds.{CLUSTERING_PROVIDER_NAME} must be a data field \
                             ID, found {id}"
                        ))
                    })
            })
            .transpose()?;
        let clustering_provider = clustering_field.as_ref().map_or_else(
            || null_lit(CLUSTERING_PROVIDER_TYPE),
            |field| Expression::column([CONTENT_STATS_FIELD_NAME, field.name(), LOWER_BOUND]),
        );
        Ok(Self {
            content_stats: StructType::new_unchecked(clustering_field),
            clustering_provider,
        })
    }
}

/// The Delta stats a read emits as `Add.stats_parsed`, converted from each entry's `content_stats`
/// and `record_count`.
pub(crate) struct StatsRead {
    /// The physical Delta stats schema: the type of `Add.stats_parsed`.
    schema: SchemaRef,
    /// The `content_stats` backing [`Self::schema`] (see [`projected_stats_schema`]), or `None`
    /// when none of its stats are recorded in `content_stats`.
    content_stats: Option<StructType>,
    /// Evaluates an entry row to its `Add.stats_parsed`.
    expression: ExpressionRef,
    /// The predicate leaf manifests are skipped by, or `None` to read every leaf.
    skipping: Option<SkippingPredicate>,
}

/// The Delta stats to read from an AMT checkpoint's content tree as `Add.stats_parsed`, and the
/// scan predicate to skip the tree's leaf manifests by.
pub(crate) struct AmtStatsRequest<'a> {
    /// The physical Delta stats schema: the type of `Add.stats_parsed`.
    schema: &'a StructType,
    skipping: Option<SkippingPredicate>,
}

impl<'a> AmtStatsRequest<'a> {
    /// Requests the physical Delta stats `schema` (see [`StatsRead::try_new`] for its
    /// requirements), skipping the leaf manifests whose stats rule out `predicate`. The
    /// predicate's references to columns outside `stats_columns` cannot rule out a leaf.
    pub(crate) fn new(
        schema: &'a StructType,
        predicate: Option<PredicateRef>,
        stats_columns: &HashSet<ColumnName>,
    ) -> Self {
        let skipping = predicate.map(|predicate| SkippingPredicate {
            predicate,
            stats_columns: stats_columns.clone(),
        });
        Self { schema, skipping }
    }

    /// The physical Delta stats schema: the type of `Add.stats_parsed`.
    pub(crate) fn schema(&self) -> &'a StructType {
        self.schema
    }
}

/// A scan predicate over physical column names, with the physical leaf columns whose stats can
/// rule out a leaf manifest.
#[derive(Clone)]
struct SkippingPredicate {
    predicate: PredicateRef,
    stats_columns: HashSet<ColumnName>,
}

impl StatsRead {
    /// Plans reading the stats `request` asks for from `checkpoint`'s content tree.
    ///
    /// `content_stats` is keyed by Parquet field ID, which the Delta stats schema does not carry,
    /// so the IDs come from the checkpoint's own metadata: the schema the manifests were written
    /// with. Every column of the requested schema must therefore be a column of the checkpoint's
    /// physical schema, in the same order and with the same type.
    pub(crate) fn try_new(
        checkpoint: &CheckpointAction,
        request: &AmtStatsRequest<'_>,
    ) -> Result<Self> {
        let metadata = checkpoint.metadata();
        let mode = column_mapping_mode(checkpoint.protocol(), &metadata.parse_table_properties());
        let physical_schema = metadata.parse_schema()?.make_physical(mode)?;
        Ok(Self::from_physical_schema(&physical_schema, request)?)
    }

    /// Like [`Self::try_new`], with the field IDs taken from `physical_schema`, the physical
    /// schema the manifests were written with.
    fn from_physical_schema(
        physical_schema: &StructType,
        request: &AmtStatsRequest<'_>,
    ) -> KernelResult<Self> {
        let schema = request.schema;
        let content_stats = projected_stats_schema(physical_schema, schema)?;
        let expression = parsed_stats_expression(physical_schema, schema)?;
        Ok(Self {
            schema: Arc::new(schema.clone()),
            content_stats: (content_stats.num_fields() > 0).then_some(content_stats),
            expression: Arc::new(expression),
            skipping: request.skipping.clone(),
        })
    }

    /// Builds the filter deciding which root manifest entries' leaves to read, over root batches of
    /// `root_schema`, or `None` to read every leaf.
    ///
    /// The filter converts each root entry's `content_stats` into Delta stats with
    /// [`Self::expression`], the same conversion that fills `Add.stats_parsed`, and evaluates the
    /// predicate over them with the Delta [`DataSkippingFilter`]. A `DataManifest` entry's stats
    /// aggregate those of the leaf's entries, and the Delta V4 metadata RFC requires an aggregate
    /// to be null when any entry lacks that stat, so they bound every row of the leaf.
    ///
    /// A filter that cannot be built is not an error: skipping is an optimization, and the leaf's
    /// files still pass through data skipping during log replay.
    fn leaf_filter(
        &self,
        engine: &dyn Engine,
        root_schema: SchemaRef,
    ) -> Option<DataSkippingFilter> {
        let skipping = self.skipping.as_ref()?;
        // Without `content_stats` every converted stat is null, so no leaf could be ruled out.
        self.content_stats.as_ref()?;
        DataSkippingFilter::new(
            engine,
            Some(skipping.predicate.clone()),
            Some(&self.schema),
            self.expression.clone(),
            // TODO(#3320): pass partition values once the content tree carries them.
            None,
            Arc::new(null_lit(DataType::BOOLEAN)),
            // No root entry is a Remove whose partition predicate needs guarding.
            Arc::new(lit(true)),
            root_schema,
            &skipping.stats_columns,
            None,
        )
    }
}

/// A leaf manifest referenced by a live root `DataManifest` entry: where to read it, and the
/// parent values its entries inherit or are filtered by.
struct LeafRef {
    /// The resolved leaf manifest file to read.
    file_meta: FileMeta,
    /// Tracking info of the referencing root `DataManifest` entry.
    parent_info: TrackingInfo,
    /// Which of the leaf's entries the root entry's `manifest_info.dv` removes;
    /// [`Predicate::FALSE`] when the entry has no `manifest_info.dv`.
    removed: Predicate,
    /// The root entry's `manifest_info.format_version`: the format version the leaf was written
    /// with.
    format_version: i32,
    /// Whether the root entry's stats rule out every row of the leaf, so it is not read.
    skipped: bool,
}

/// The columns [`LeafRef::try_from_getters`] reads from a [`LeafRefProjection`] batch, in getter
/// order: the root entry's own fields followed by [`TRACKING_COLUMNS`].
static LEAF_REF_COLUMNS: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
    let (tracking_names, tracking_types) = TRACKING_COLUMNS.as_ref();
    let names = [
        ColumnName::new([LOCATION]),
        ColumnName::new([FILE_SIZE_IN_BYTES]),
        ColumnName::new([MANIFEST_INFO, MANIFEST_DV]),
        ColumnName::new([MANIFEST_INFO, FORMAT_VERSION]),
    ];
    let types = [
        DataType::STRING,
        DataType::LONG,
        DataType::BINARY,
        DataType::INTEGER,
    ];
    let names = names.into_iter().chain(tracking_names.iter().cloned());
    let types = types.into_iter().chain(tracking_types.iter().cloned());
    (names.collect(), types.collect()).into()
});

impl LeafRef {
    /// Parses one root `DataManifest` row from `getters`, which must follow [`LEAF_REF_COLUMNS`]
    /// order. The raw `location` resolves against `table_root` when relative.
    fn try_from_getters<'a>(
        row: usize,
        getters: &[&'a dyn GetData<'a>],
        table_root: &Url,
    ) -> KernelResult<Self> {
        let expected = LEAF_REF_COLUMNS.as_ref().0.len();
        if getters.len() != expected {
            return Err(KernelError::internal_error(format!(
                "Expected {expected} AMT leaf reference getters, got {}",
                getters.len()
            )));
        }
        let (fields, tracking) = getters.split_at(tracking_start(getters));
        let location: &str = fields[0].get(row, LOCATION)?;
        let size: i64 = fields[1].get(row, FILE_SIZE_IN_BYTES)?;
        let file_meta = amt_manifest_filemeta(location, size, table_root, "AMT leaf manifest")?;
        let manifest_dv: Option<&[u8]> = fields[2].get_opt(row, MANIFEST_DV)?;
        let removed = match manifest_dv {
            Some(dv) => manifest_dv_removed(Bytes::copy_from_slice(dv)).map_err(|e| {
                KernelError::invalid_checkpoint(format!(
                    "DataManifest entry '{}' has a malformed {MANIFEST_INFO}.{MANIFEST_DV}: {e}",
                    file_meta.location
                ))
            })?,
            None => Predicate::FALSE,
        };
        Ok(Self {
            file_meta,
            parent_info: TrackingInfo::try_from_getters(row, tracking)?,
            removed,
            format_version: fields[3].get(row, FORMAT_VERSION)?,
            skipped: false,
        })
    }

    /// Rejects a leaf the read path cannot yet read: one written before Iceberg v4.
    fn check_readable(&self) -> KernelResult<()> {
        let location = &self.file_meta.location;
        if self.format_version != AMT_FORMAT_VERSION {
            return Err(KernelError::unsupported(format!(
                "AMT read path only supports format version {AMT_FORMAT_VERSION} leaf \
                 manifests; DataManifest entry '{location}' has {MANIFEST_INFO}.{FORMAT_VERSION} {}",
                self.format_version
            )));
        }
        Ok(())
    }
}

/// Turns the live `DataManifest` entries of root entry batches into [`LeafRef`]s. Unknown
/// content types and statuses match no leaf reference, so batches must also go through
/// [`ManifestConverter::annotate`], whose [`known_value_checks`] reject them.
struct LeafRefProjection {
    /// Keeps the leaf references of a batch.
    filter: Arc<dyn PredicateEvaluator>,
    /// The table root relative leaf locations resolve against.
    table_root: Url,
    /// Decides which leaf references are [skipped](LeafRef::skipped), or `None` to read every
    /// leaf (see [`StatsRead::leaf_filter`]).
    leaf_filter: Option<DataSkippingFilter>,
}

impl LeafRefProjection {
    /// Builds the filter for root entry batches read with `read_schema`, resolving relative
    /// locations against `table_root` and skipping the leaves `leaf_filter` rules out.
    fn try_new(
        engine: &dyn Engine,
        read_schema: &SchemaRef,
        table_root: &Url,
        leaf_filter: Option<DataSkippingFilter>,
    ) -> KernelResult<Self> {
        let handler = engine.evaluation_handler();
        let filter = handler.new_predicate_evaluator(
            read_schema.clone(),
            Arc::new(live_entries_predicate(DataContentType::DataManifest)),
        )?;
        Ok(Self {
            filter,
            table_root: table_root.clone(),
            leaf_filter,
        })
    }

    /// The [`LeafRef`]s of `entries`, in row order.
    fn leaf_refs(&self, entries: Box<dyn EngineData>) -> KernelResult<Vec<LeafRef>> {
        let live_data_manifests = filter_by_predicate(self.filter.as_ref(), entries)?;
        let mut visitor = LeafRefVisitor {
            table_root: &self.table_root,
            leaves: Vec::new(),
        };
        visitor.visit_rows_of(live_data_manifests.as_ref())?;
        let mut leaves = visitor.leaves;
        if let Some(leaf_filter) = &self.leaf_filter {
            let keep = leaf_filter.apply(live_data_manifests.as_ref())?;
            require!(
                keep.len() == leaves.len(),
                KernelError::internal_error(format!(
                    "leaf filter selected {} rows of {} leaf references",
                    keep.len(),
                    leaves.len()
                ))
            );
            for (leaf, keep) in leaves.iter_mut().zip(keep) {
                leaf.skipped = !keep;
            }
        }
        Ok(leaves)
    }
}

/// Name of the leaf read's `_file` metadata column, which tags each batch with the leaf it came
/// from.
const LEAF_FILE_PATH_COLUMN: &str = "_file";

/// Name of the leaf read's row-index metadata column: each entry's position within its leaf, the
/// position a manifest deletion vector or backreference refers to.
const LEAF_ROW_INDEX_COLUMN: &str = "_row_index";

/// The parts of reading manifest entries as `Add` actions that depend only on the kind of manifest
/// (root or leaf): the read schema, the `Add.baseRowId` source, and the helper columns it reads.
/// The parts that depend on the specific manifest are in [`ManifestColumns`].
struct ManifestKind {
    /// The schema the manifest is read with.
    read_schema: SchemaRef,
    /// Expression producing `Add.baseRowId`.
    base_row_id: Expression,
    /// Columns the caller of [`ManifestConverter::convert`] supplies for `base_row_id`.
    helpers: SchemaRef,
    /// Conditions every entry of this kind must satisfy, checked by
    /// [`ManifestConverter::annotate`].
    checks: Vec<Check>,
    /// Conditions every entry of this kind that becomes an `Add` must satisfy, checked by
    /// [`ManifestConverter::convert`].
    selected_checks: Vec<Check>,
}

impl ManifestKind {
    /// A root manifest, read as [`ContentTreeNodeEntry::to_schema_with_content_stats`] with
    /// `content_stats`. `Add.baseRowId` is the entry's `tracking.first_row_id`, which
    /// [`root_tracking_checks`] require to be non-null.
    fn root(content_stats: Option<StructType>) -> Self {
        Self {
            read_schema: Arc::new(ContentTreeNodeEntry::to_schema_with_content_stats(
                content_stats,
            )),
            base_row_id: col!(TRACKING, FIRST_ROW_ID),
            helpers: schema_ref! {},
            checks: known_value_checks()
                .into_iter()
                .chain(unsupported_entry_checks())
                .collect(),
            selected_checks: selected_entry_checks()
                .into_iter()
                .chain(root_tracking_checks())
                .collect(),
        }
    }

    /// A leaf manifest: the root read schema plus the [`LEAF_FILE_PATH_COLUMN`] and
    /// [`LEAF_ROW_INDEX_COLUMN`] metadata columns that address entries by position. `Add.baseRowId`
    /// is the `first_row_id` the reader resolves for each entry.
    fn leaf(content_stats: Option<StructType>) -> Self {
        let entries = ContentTreeNodeEntry::to_schema_with_content_stats(content_stats);
        let metadata = [
            StructField::create_metadata_column(
                LEAF_FILE_PATH_COLUMN,
                MetadataColumnSpec::FilePath,
            ),
            StructField::create_metadata_column(
                LEAF_ROW_INDEX_COLUMN,
                MetadataColumnSpec::RowIndex,
            ),
        ];
        Self {
            read_schema: schema_with(&entries, &StructType::new_unchecked(metadata)),
            base_row_id: col!(FIRST_ROW_ID_HELPER),
            helpers: FIRST_ROW_ID_HELPER_SCHEMA.clone(),
            // A leaf holds only `Data` entries, which the leaf checks reject other content types
            // for, so the unsupported-entry checks cannot fail there.
            checks: known_value_checks()
                .into_iter()
                .chain(leaf_entry_checks())
                .collect(),
            selected_checks: selected_entry_checks(),
        }
    }
}

/// Column appended to a leaf entry batch holding each entry's resolved `first_row_id`; read as
/// `Add.baseRowId`.
const FIRST_ROW_ID_HELPER: &str = "_firstRowId";

/// Schema of the appended [`FIRST_ROW_ID_HELPER`] column.
static FIRST_ROW_ID_HELPER_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable FIRST_ROW_ID_HELPER: LONG,
};

/// Column appended to the kept entries of a batch holding each entry's `location` encoded into the
/// RFC 2396 form `Add.path` uses, or null when encoding leaves it unchanged.
const ENCODED_PATH_HELPER: &str = "_encodedPath";

/// Column [`ManifestConverter::convert`] appends to the kept entries before the `Add` transform.
static ADD_HELPER_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable ENCODED_PATH_HELPER: STRING,
};

/// Column holding the `sequence_number` of the root entry referencing the entry's leaf.
const PARENT_SEQUENCE_NUMBER_COLUMN: &str = "_parentSequenceNumber";

/// Column holding whether an entry becomes an `Add` (see [`selected_predicate`]).
const SELECTED_COLUMN: &str = "_selected";

/// The per-manifest columns appended to each entry batch: [`PARENT_SEQUENCE_NUMBER_COLUMN`] and
/// [`SELECTED_COLUMN`] (see [`selected_predicate`]). A leaf takes the values from the root
/// `DataManifest` entry that references it; a root manifest uses [`Self::none`].
struct ManifestColumns {
    /// Which entries the parent's manifest deletion vector removes.
    removed: Predicate,
    /// The parent's `sequence_number`, which a leaf entry without one inherits.
    sequence_number: Option<i64>,
}

impl ManifestColumns {
    /// For a root manifest's entries: none is removed and none inherits a sequence number.
    fn none() -> Self {
        Self {
            removed: Predicate::FALSE,
            sequence_number: None,
        }
    }

    /// For a leaf's entries: `removed` matches those the parent's manifest deletion vector removes,
    /// and an entry without a `sequence_number` inherits `sequence_number`.
    fn leaf(sequence_number: i64, removed: Predicate) -> Self {
        Self {
            removed,
            sequence_number: Some(sequence_number),
        }
    }

    /// The schema of a batch read with `read_schema` once these columns are appended.
    fn schema(read_schema: &StructType) -> SchemaRef {
        schema_with(read_schema, &MANIFEST_COLUMNS_SCHEMA)
    }

    /// The expression appending these values to an entry batch, producing [`Self::schema`].
    fn expression(self) -> KernelResult<ExpressionRef> {
        // Appended in `MANIFEST_COLUMNS_SCHEMA` order.
        let patch = ExpressionStructPatchBuilder::new()
            .append(lit(self.sequence_number))
            .append(Expression::from(selected_predicate(self.removed)));
        Ok(Arc::new(Expression::struct_patch(patch)?))
    }
}

/// Schema of the [`ManifestColumns`] appended to an entry batch.
static MANIFEST_COLUMNS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable PARENT_SEQUENCE_NUMBER_COLUMN: LONG,
    nullable SELECTED_COLUMN: BOOLEAN,
};

/// The evaluators that convert entry batches of one kind of manifest (root or leaf) into
/// `Add`-action batches, built once per read and shared by every manifest of that kind. Each
/// manifest converts with a [`ManifestConverter`] that appends its own [`ManifestColumns`].
struct EntryTransform {
    /// The schema entry batches are read with.
    read_schema: SchemaRef,
    /// [`Self::read_schema`] followed by the [`ManifestColumns`].
    marked_schema: SchemaRef,
    /// Checks the kind's [`ManifestKind::checks`] on annotated batches.
    checker: ConditionChecker,
    /// Keeps the rows of a batch whose [`SELECTED_COLUMN`] is true.
    selection_filter: Arc<dyn PredicateEvaluator>,
    /// Checks the kind's [`ManifestKind::selected_checks`] on the kept rows.
    selected_checker: ConditionChecker,
    /// Checks the deletion vector locations of the kept rows.
    dv_locations: DeletionVectorLocationCheck,
    /// The kind's [`ManifestKind::helpers`].
    helpers: SchemaRef,
    /// Evaluates a selected entry batch with the [`Self::helpers`] columns.
    evaluator: Arc<dyn ExpressionEvaluator>,
}

impl EntryTransform {
    /// Builds the evaluators for manifests of `kind`.
    fn try_new(engine: &dyn Engine, ctx: &ReadContext, kind: ManifestKind) -> KernelResult<Self> {
        let handler = engine.evaluation_handler();
        let marked_schema = ManifestColumns::schema(&kind.read_schema);
        let checker =
            ConditionChecker::try_new(handler.as_ref(), marked_schema.clone(), kind.checks)?;
        let augmented_schema = schema_with(&marked_schema, &kind.helpers);
        let selection_filter = handler.new_predicate_evaluator(
            augmented_schema.clone(),
            Arc::new(Predicate::from_expr(col!(SELECTED_COLUMN))),
        )?;
        let selected_checker = ConditionChecker::try_new(
            handler.as_ref(),
            augmented_schema.clone(),
            kind.selected_checks,
        )?;
        let dv_locations =
            DeletionVectorLocationCheck::try_new(handler.as_ref(), augmented_schema.clone())?;
        let evaluator = handler.new_expression_evaluator(
            schema_with(&augmented_schema, &ADD_HELPER_SCHEMA),
            Arc::new(build_entry_to_add_expression(ctx, &kind.base_row_id)?),
            DataType::from(ctx.add_schema().as_ref().clone()),
        )?;
        Ok(Self {
            read_schema: kind.read_schema,
            marked_schema,
            checker,
            selection_filter,
            selected_checker,
            dv_locations,
            helpers: kind.helpers,
            evaluator,
        })
    }
}

/// Converts the entry batches of one manifest into `Add`-action batches, with the shared
/// [`EntryTransform`] of its kind and the manifest's own [`ManifestColumns`].
struct ManifestConverter {
    /// The evaluators shared by every manifest of this kind.
    transform: Arc<EntryTransform>,
    /// Appends the manifest's [`ManifestColumns`] to an entry batch.
    marker: Arc<dyn ExpressionEvaluator>,
}

impl ManifestConverter {
    /// Builds the converter for one manifest converted with `transform`, whose entries take
    /// `parent`.
    fn try_new(
        engine: &dyn Engine,
        transform: Arc<EntryTransform>,
        parent: ManifestColumns,
    ) -> KernelResult<Self> {
        let marker = engine.evaluation_handler().new_expression_evaluator(
            transform.read_schema.clone(),
            parent.expression()?,
            transform.marked_schema.as_ref().clone().into(),
        )?;
        Ok(Self { transform, marker })
    }

    /// Appends the manifest's [`ManifestColumns`] to an entry batch read with
    /// [`EntryTransform::read_schema`], producing the input of [`Self::convert`].
    ///
    /// # Errors
    /// Returns the error of the first entry that fails one of the kind's [`ManifestKind::checks`]
    /// or the [`UnsupportedEntryVisitor`] checks.
    fn annotate(&self, entries: &dyn EngineData) -> KernelResult<Box<dyn EngineData>> {
        let annotated = self.marker.evaluate(entries)?;
        self.transform.checker.check(annotated.as_ref())?;
        UnsupportedEntryVisitor.visit_rows_of(annotated.as_ref())?;
        Ok(annotated)
    }

    /// Translates a [`Self::annotate`]d entry batch into an `Add`-action batch holding only the
    /// entries that read as live data files. `helper_columns` are the kind's
    /// [`ManifestKind::helpers`], one value per entry.
    ///
    /// An entry becomes an `Add` when its `content_type` is [`DataContentType::Data`], its tracking
    /// status is [live](TrackingStatus::is_live), and it is not removed; every other entry is
    /// dropped. [`DataContentType::DataManifest`] entries are dropped too: expanding a leaf
    /// manifest into its data files is the caller's responsibility. Only the kept entries go
    /// through the `Add`-specific checks. The result has schema [`ReadContext::add_schema`].
    ///
    /// # Errors
    /// Returns an error if a kept entry fails one of the kind's [`ManifestKind::selected_checks`],
    /// has a deletion vector with no `Add` equivalent, has a `location` that cannot be encoded as
    /// an `Add.path` (see [`amt_location_to_add_path`]), has a deletion vector offset or size that
    /// does not fit in an i32, or if an evaluator fails to evaluate.
    fn convert(
        &self,
        annotated: &dyn EngineData,
        helper_columns: Vec<ArrayData>,
    ) -> KernelResult<Box<dyn EngineData>> {
        let transform = &self.transform;
        let augmented = annotated.append_columns(transform.helpers.clone(), helper_columns)?;
        let selected_entries = filter_by_predicate(transform.selection_filter.as_ref(), augmented)?;
        transform
            .selected_checker
            .check(selected_entries.as_ref())?;
        transform.dv_locations.check(selected_entries.as_ref())?;
        let mut paths = EncodedPathVisitor::default();
        paths.visit_rows_of(selected_entries.as_ref())?;
        let with_paths = selected_entries.append_columns(
            ADD_HELPER_SCHEMA.clone(),
            vec![ArrayData::try_new(
                ArrayType::new(DataType::STRING, true),
                paths.encoded_paths,
            )?],
        )?;
        transform
            .evaluator
            .evaluate(with_paths.as_ref())
            .map_err(|e| {
                KernelError::generic(format!(
                    "Failed to convert AMT entries to Add actions (deletion vector offset and \
                     size must fit in an i32): {e}"
                ))
            })
    }
}

/// Converts the entry batches of one leaf manifest into `Add` actions, filling null tracking
/// fields from the root `DataManifest` entry that references the leaf and dropping the entries its
/// manifest deletion vector removes.
struct LeafReadContext {
    /// Next unassigned `first_row_id`.
    next_first_row_id: i64,
    /// Converts the leaf's entry batches.
    converter: ManifestConverter,
}

impl LeafReadContext {
    /// Creates a context for the leaf at `location`, referenced by a root `DataManifest` entry with
    /// tracking info `parent`. `removed` matches the leaf entries the parent's manifest deletion
    /// vector removes. `transform` must be built for [`ManifestKind::leaf`].
    ///
    /// # Errors
    /// Returns an error if `parent` has a null `sequence_number` or `first_row_id`, or if the
    /// evaluator cannot be constructed.
    fn new(
        engine: &dyn Engine,
        transform: &Arc<EntryTransform>,
        location: &str,
        parent: &TrackingInfo,
        removed: Predicate,
    ) -> KernelResult<Self> {
        // Root entries always carry explicit tracking values since nothing above them can be
        // inherited from, so a null here is a malformed root rather than a value to inherit.
        let require = |value: Option<i64>, field: &str| {
            value.ok_or_else(|| {
                KernelError::missing_data(format!(
                    "AMT parent DataManifest entry is missing required tracking field '{field}' \
                     (leaf manifest '{location}')"
                ))
            })
        };
        let parent_sequence_number = require(parent.sequence_number, SEQUENCE_NUMBER)?;
        let next_first_row_id = require(parent.first_row_id, FIRST_ROW_ID)?;
        Ok(Self {
            next_first_row_id,
            converter: ManifestConverter::try_new(
                engine,
                Arc::clone(transform),
                ManifestColumns::leaf(parent_sequence_number, removed),
            )?,
        })
    }

    /// Converts one batch of leaf entries into an `Add`-action batch (see
    /// [`ManifestConverter::convert`]). Batches must be passed in manifest order, since null
    /// `first_row_id` values are assigned sequentially across them.
    ///
    /// Entries the manifest deletion vector removes are dropped, but they still take part in
    /// `first_row_id` assignment, so a surviving entry's row IDs do not change when an earlier
    /// entry is removed. They are validated like any other leaf entry, except that their
    /// `Add`-specific checks are skipped.
    ///
    /// # Errors
    /// Returns an error if an entry fails the [`leaf_entry_checks`], if its `first_row_id` cannot
    /// be assigned (see [`LeafEntryVisitor`]), or any error from [`ManifestConverter::convert`].
    fn convert_leaf_entries_to_add_actions(
        &mut self,
        entries: &dyn EngineData,
    ) -> KernelResult<Box<dyn EngineData>> {
        let annotated = self.converter.annotate(entries)?;
        let (first_row_ids, next_first_row_id) =
            assign_first_row_ids(annotated.as_ref(), self.next_first_row_id)?;
        let adds = self
            .converter
            .convert(annotated.as_ref(), vec![first_row_ids])?;
        // Only update `self` once the whole batch succeeds.
        self.next_first_row_id = next_first_row_id;
        Ok(adds)
    }
}

// === Helpers ===

/// The predicate matching the leaf entries `manifest_dv` removes, by their `_row_index`. A position
/// past the leaf's last entry matches no entry.
fn manifest_dv_removed(manifest_dv: impl Into<Bytes>) -> KernelResult<Predicate> {
    Predicate::try_mumbling_bitmap_contains(manifest_dv, col!(LEAF_ROW_INDEX_COLUMN))
}

/// `schema` followed by the fields of `extra`.
fn schema_with(schema: &StructType, extra: &StructType) -> SchemaRef {
    Arc::new(StructType::new_unchecked(
        schema.fields().chain(extra.fields()).cloned(),
    ))
}

/// Index of the first of the [`TRACKING_COLUMNS`] getters that end `getters`.
fn tracking_start(getters: &[&dyn GetData<'_>]) -> usize {
    getters
        .len()
        .saturating_sub(TRACKING_COLUMNS.as_ref().0.len())
}

/// Iterator of `Add`-action batches for all live leaf manifests, read in a single request.
struct LeafToAddActions {
    /// Per-leaf contexts retained until the stream ends or an error poisons the reader.
    pending: HashMap<String, LeafReadContext>,
    /// Batches of the leaves being read; `None` once they are exhausted.
    /// Batches may arrive in any leaf order or interleaved, but each batch must contain rows from
    /// a single leaf tagged in `_file`, with each leaf's batches and rows in file order.
    batches: Option<FileDataReadResultIterator>,
}

impl LeafToAddActions {
    /// Validates and reads the leaves not [skipped](LeafRef::skipped), stopping when
    /// `cancellation_token` is cancelled. Returns `None` when no leaf is left to read, so no leaf
    /// evaluators are built.
    ///
    /// # Errors
    /// Returns an error if two leaves share a location (their batches could not be told apart), if
    /// a leaf to read cannot yet be read (see [`LeafRef::check_readable`]), if a leaf's
    /// context cannot be built (see [`LeafReadContext::new`]), or if the engine fails to start the
    /// read.
    fn try_new(
        engine: &dyn Engine,
        leaves: Vec<LeafRef>,
        ctx: &ReadContext,
        cancellation_token: Option<&CancellationTokenRef>,
    ) -> KernelResult<Option<Self>> {
        let mut seen = HashSet::new();
        if let Some(dup) = leaves.iter().find(|l| !seen.insert(&l.file_meta.location)) {
            return Err(KernelError::invalid_checkpoint(format!(
                "AMT root manifest references leaf manifest '{}' more than once",
                dup.file_meta.location
            )));
        }
        if leaves.iter().all(|leaf| leaf.skipped) {
            return Ok(None);
        }
        let transform = Arc::new(EntryTransform::try_new(
            engine,
            ctx,
            ManifestKind::leaf(ctx.content_stats()),
        )?);
        let (pending, files): (HashMap<_, _>, Vec<_>) = leaves
            .into_iter()
            .filter(|leaf| !leaf.skipped)
            .map(|leaf| {
                leaf.check_readable()?;
                let location = leaf.file_meta.location.to_string();
                let context = LeafReadContext::new(
                    engine,
                    &transform,
                    &location,
                    &leaf.parent_info,
                    leaf.removed,
                )?;
                Ok(((location, context), leaf.file_meta))
            })
            .collect::<KernelResult<_>>()?;
        let batches = engine
            .parquet_handler()
            .read_parquet_files_with_cancellation(
                &files,
                transform.read_schema.clone(),
                None,
                cancellation_token.cloned(),
            )?;
        Ok(Some(Self {
            pending,
            batches: Some(batches),
        }))
    }

    /// Converts a batch using the context of the leaf named by its `_file` value.
    fn convert_to_add_actions(
        &mut self,
        batch: &dyn EngineData,
    ) -> KernelResult<Box<dyn EngineData>> {
        let file = file_path_of(batch)?;
        let Some(context) = self.pending.get_mut(&file) else {
            return Err(KernelError::internal_error(format!(
                "AMT leaf manifest batch from '{file}' matches no remaining leaf manifest"
            )));
        };
        context.convert_leaf_entries_to_add_actions(batch)
    }
}

impl Iterator for LeafToAddActions {
    type Item = KernelResult<Box<dyn EngineData>>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let Some(next) = self.batches.as_mut()?.next() else {
                // Dropping the batches fuses the iterator; clearing `pending` frees the leaf
                // contexts before the iterator itself is dropped.
                self.batches = None;
                self.pending.clear();
                return None;
            };
            let result = match next {
                // An empty batch carries no `_file` to group by, and no actions.
                Ok(batch) if batch.is_empty() => continue,
                Ok(batch) => self.convert_to_add_actions(batch.as_ref()),
                Err(e) => Err(e),
            };
            match &result {
                // A batch whose entries are all dropped carries no actions.
                Ok(adds) if adds.is_empty() => continue,
                // Fail every later batch rather than convert it with stale `first_row_id` values.
                Err(_) => self.pending.clear(),
                Ok(_) => {}
            }
            return Some(result);
        }
    }
}

/// Reads the `_file` value of `batch`'s first row. A batch never spans files, so this names the
/// file of every row.
///
/// # Errors
/// Returns an error if `batch` is empty or its `_file` is null.
fn file_path_of(batch: &dyn EngineData) -> KernelResult<String> {
    let mut visitor = FilePathVisitor::default();
    visitor.visit_rows_of(batch)?;
    visitor
        .file_path
        .ok_or_else(|| KernelError::missing_data("AMT leaf manifest batch has no `_file` value"))
}

/// Captures the first row's [`LEAF_FILE_PATH_COLUMN`] value; see [`file_path_of`].
#[derive(Default)]
struct FilePathVisitor {
    file_path: Option<String>,
}

impl RowVisitor for FilePathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            (
                vec![ColumnName::new([LEAF_FILE_PATH_COLUMN])],
                vec![DataType::STRING],
            )
                .into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        if row_count > 0 && self.file_path.is_none() {
            self.file_path = getters[0].get_opt(0, LEAF_FILE_PATH_COLUMN)?;
        }
        Ok(())
    }
}

/// The entries that become `Add` actions: live `Data` entries that `removed` does not match.
fn selected_predicate(removed: Predicate) -> Predicate {
    Predicate::and(
        live_entries_predicate(DataContentType::Data),
        Predicate::not(removed),
    )
}

/// The [live](TrackingStatus::is_live) entries of `content_type`.
fn live_entries_predicate(content_type: DataContentType) -> Predicate {
    Predicate::and(
        Predicate::eq(Expression::column([CONTENT_TYPE]), lit(content_type)),
        live_status_predicate(),
    )
}

/// The entries whose tracking status is [live](TrackingStatus::is_live).
fn live_status_predicate() -> Predicate {
    column_in(&[TRACKING, TRACKING_STATUS], TrackingStatus::LIVE)
}

/// The entries whose `column` equals one of `values`.
fn column_in<T: Into<Scalar>>(column: &[&str], values: impl IntoIterator<Item = T>) -> Predicate {
    let column = || Expression::column(column.iter().copied());
    Predicate::or_from(
        values
            .into_iter()
            .map(|value| Predicate::eq(column(), lit(value))),
    )
}

/// Rejects entries with an unknown content-type or tracking-status value.
fn known_value_checks() -> Vec<Check> {
    vec![
        Check::new(
            "UnknownContentType",
            column_in(&[CONTENT_TYPE], DataContentType::ALL),
            vec![column_name!(CONTENT_TYPE)],
            |values| unknown_enum_error(values, CONTENT_TYPE, DataContentType::try_from_repr),
        ),
        Check::new(
            "UnknownTrackingStatus",
            column_in(&[TRACKING, TRACKING_STATUS], TrackingStatus::ALL),
            vec![ColumnName::new([TRACKING, TRACKING_STATUS])],
            |values| unknown_enum_error(values, TRACKING_STATUS, TrackingStatus::try_from_repr),
        ),
    ]
}

/// Rejects a live delete manifest root entry rather than silently dropping it, since dropping it
/// would read the rows it deletes back as live.
fn unsupported_entry_checks() -> Vec<Check> {
    vec![Check::new(
        "LiveDeleteManifest",
        Predicate::not(live_entries_predicate(DataContentType::DeleteManifest)),
        vec![column_name!(LOCATION)],
        |values| {
            KernelError::unsupported(format!(
                "AMT read path does not yet support live {:?} entry '{}'",
                DataContentType::DeleteManifest,
                diagnostic(values, 0)
            ))
        },
    )]
}

/// Conditions a kept entry must satisfy to become an `Add` (see [`selected_predicate`]).
fn selected_entry_checks() -> Vec<Check> {
    let spec_id = || col!(PARTITION_SPEC_ID);
    vec![Check::new(
        "NonZeroPartitionSpec",
        Predicate::or(
            Predicate::is_null(spec_id()),
            Predicate::eq(spec_id(), lit(0)),
        ),
        vec![column_name!(LOCATION), column_name!(PARTITION_SPEC_ID)],
        |values| {
            KernelError::unsupported(format!(
                "AMT read path does not yet support partition specs; entry '{}' has \
                     {PARTITION_SPEC_ID} {}",
                diagnostic(values, 0),
                diagnostic(values, 1)
            ))
        },
    )]
    .into_iter()
    // In the order a reader would hit them: the file, its deletion vector, its modifications.
    .chain(deletion_vector_checks())
    .chain([
        // A modification is the only reason to set `modified_snapshot_id`, and a deletion vector
        // is the only one this path recognizes, so a DV-less entry carrying one has an
        // unrecognized modification.
        Check::new(
            "UnrecognizedModification",
            Predicate::or(
                Predicate::is_null(Expression::column([TRACKING, MODIFIED_SNAPSHOT_ID])),
                Predicate::is_not_null(Expression::column([DV_INFO])),
            ),
            vec![column_name!(LOCATION)],
            |values| {
                unsupported_modification(diagnostic(values, 0), "non-null", MODIFIED_SNAPSHOT_ID)
            },
        ),
    ])
    .collect()
}

/// The error for the entry at `location` whose `field` is `state` (e.g. `non-null`), marking a
/// modification a plain `Add` would drop.
fn unsupported_modification(location: &str, state: &str, field: &str) -> KernelError {
    KernelError::unsupported(format!(
        "AMT read path does not yet support a live entry with column files or an unrecognized \
         modification (entry '{location}' has {state} '{field}')"
    ))
}

/// The error for an entry whose `column` holds the unknown enum value in the first of `values`.
fn unknown_enum_error<T>(
    values: &[Option<&str>],
    column: &str,
    try_from_repr: fn(i32) -> KernelResult<T>,
) -> KernelError {
    match diagnostic_i32(values, 0, column).and_then(try_from_repr) {
        Ok(_) => KernelError::internal_error(format!(
            "AMT {column} value '{}' failed its check but is known",
            diagnostic(values, 0)
        )),
        Err(e) => e,
    }
}

/// A root entry that becomes an `Add` must carry its own `first_row_id` and `sequence_number`: a
/// root has no parent to inherit them from, and they become the `Add`'s row-tracking fields.
fn root_tracking_checks() -> Vec<Check> {
    let required = |field: &str| Predicate::is_not_null(Expression::column([TRACKING, field]));
    vec![
        Check::new(
            "RootMissingFirstRowId",
            required(FIRST_ROW_ID),
            vec![column_name!(LOCATION)],
            |values| missing_root_tracking_field(FIRST_ROW_ID, values),
        ),
        Check::new(
            "RootMissingSequenceNumber",
            required(SEQUENCE_NUMBER),
            vec![column_name!(LOCATION)],
            |values| missing_root_tracking_field(SEQUENCE_NUMBER, values),
        ),
    ]
}

/// The error for a root entry, whose location is the first of `values`, without tracking `field`.
fn missing_root_tracking_field(field: &str, values: &[Option<&str>]) -> KernelError {
    KernelError::missing_data(format!(
        "AMT root manifest entry '{}' is missing required tracking field '{field}'",
        diagnostic(values, 0)
    ))
}

/// What every leaf entry must satisfy: it is a `Data` entry, and a live entry that is not `Added`
/// has a `sequence_number`.
fn leaf_entry_checks() -> Vec<Check> {
    let added = || {
        Predicate::eq(
            Expression::column([TRACKING, TRACKING_STATUS]),
            lit(TrackingStatus::Added),
        )
    };
    let location = || ColumnName::new([LOCATION]);
    vec![
        Check::new(
            "LeafNonDataEntry",
            Predicate::eq(
                Expression::column([CONTENT_TYPE]),
                lit(DataContentType::Data),
            ),
            vec![location(), ColumnName::new([CONTENT_TYPE])],
            |values| match diagnostic_i32(values, 1, CONTENT_TYPE)
                .and_then(DataContentType::try_from_repr)
            {
                Ok(content_type) => KernelError::generic(format!(
                    "AMT leaf manifest entry '{}' has content type {content_type:?}; leaf \
                         manifests may only contain Data entries",
                    diagnostic(values, 0)
                )),
                Err(e) => e,
            },
        ),
        Check::new(
            "LeafLiveNonAddedMissingSequenceNumber",
            Predicate::or_from([
                added(),
                Predicate::not(live_status_predicate()),
                Predicate::is_not_null(Expression::column([TRACKING, SEQUENCE_NUMBER])),
            ]),
            vec![location()],
            |values| missing_tracking_field(SEQUENCE_NUMBER, values),
        ),
    ]
}

/// The error for a live non-`Added` leaf entry, whose location is the first of `values`, that has
/// a null tracking `field`.
fn missing_tracking_field(field: &str, values: &[Option<&str>]) -> KernelError {
    KernelError::missing_data(format!(
        "AMT content-tree live non-Added leaf entry has a null '{field}' (entry '{}')",
        diagnostic(values, 0)
    ))
}

/// Resolves each leaf entry's `first_row_id`, starting from `seed`. Returns the per-row values and
/// the next unassigned row ID.
///
/// An entry with a `first_row_id` keeps it. A live entry without one, including one the manifest
/// deletion vector removes, gets the next unassigned ID, which then advances by the entry's
/// `record_count`. A non-live entry without one keeps a null `first_row_id` and does not advance
/// it. This is Iceberg V4's [first row ID inheritance]: an assigned `first_row_id` is the
/// manifest's `first_row_id` plus the `record_count` of every earlier entry assigned one.
///
/// # Errors
/// See [`LeafEntryVisitor`].
///
/// [first row ID inheritance]: https://iceberg.apache.org/spec/#first-row-id-inheritance
fn assign_first_row_ids(entries: &dyn EngineData, seed: i64) -> KernelResult<(ArrayData, i64)> {
    let mut visitor = LeafEntryVisitor::new(seed);
    visitor.visit_rows_of(entries)?;
    let first_row_ids =
        ArrayData::try_new(ArrayType::new(DataType::LONG, true), visitor.first_row_ids)?;
    Ok((first_row_ids, visitor.next_first_row_id))
}

/// Builds the transform mapping a [`ContentTreeNodeEntry`] row to a `{ add: Add }` struct matching
/// [`ReadContext::add_schema`].
///
/// `ctx` supplies the fields the AMT entry cannot; `base_row_id` produces `Add.baseRowId`, whose
/// derivation differs between root and leaf entries. A leaf entry with a null `sequence_number`
/// inherits its parent's (see [`PARENT_SEQUENCE_NUMBER_COLUMN`]).
fn build_entry_to_add_expression(
    ctx: &ReadContext,
    base_row_id: &Expression,
) -> KernelResult<Expression> {
    // TODO(#3320): read partition values from the entry's `partition` tuple once the read path
    // carries a partition spec; the AMT root written by the minimal blind-append path is
    // unpartitioned. The map type is taken from the action schema so its value-nullability
    // matches `Add.partitionValues`.
    let empty_partition_values = lit(Scalar::Map(MapData::try_new(
        partition_values_map_type()?,
        Vec::<(Scalar, Scalar)>::new(),
    )?));

    // `struct_expr_from_schema` fills every unmatched (nullable) field with a typed null.
    let add = struct_expr_from_schema(&ctx.action_schema(), |name| {
        Some(match name {
            n if n == PATH_NAME => Expression::coalesce([
                Expression::column([ENCODED_PATH_HELPER]),
                Expression::column([LOCATION]),
            ]),
            // TODO(#3320): read partition values from the entry's `partition` tuple once the read
            // path carries a partition spec.
            n if n == PARTITION_VALUES_NAME => empty_partition_values.clone(),
            n if n == SIZE_NAME => Expression::column([FILE_SIZE_IN_BYTES]),
            n if n == TAGS_NAME => Expression::column([TAGS]),
            // The AMT entry carries neither of these; both come from the caller's `ReadContext`.
            n if n == MODIFICATION_TIME_NAME => lit(ctx.modification_time),
            n if n == DATA_CHANGE_NAME => lit(ctx.data_change),
            n if n == DELETION_VECTOR_NAME => add_deletion_vector_expression(),
            n if n == BASE_ROW_ID_NAME => base_row_id.clone(),
            n if n == DEFAULT_ROW_COMMIT_VERSION_NAME => expr!(coalesce(
                path(TRACKING, SEQUENCE_NUMBER),
                path(PARENT_SEQUENCE_NUMBER_COLUMN),
            )),
            n if n == STATS_PARSED => ctx.stats.as_ref()?.expression.as_ref().clone(),
            n if n == CLUSTERING_PROVIDER_NAME => ctx.file_metadata.clustering_provider.clone(),
            _ => return None,
        })
    })?;

    // The schema is a single `add` field wrapping the action struct.
    struct_expr_from_schema(&ctx.add_schema(), |name| match name {
        ADD_NAME => Some(add.clone()),
        _ => None,
    })
}

/// The [`MapType`] of `Add.partitionValues`, read from the action schema so callers match its
/// declared value-nullability.
fn partition_values_map_type() -> KernelResult<MapType> {
    match ADD_SCHEMA
        .field(PARTITION_VALUES_NAME)
        .map(StructField::data_type)
    {
        Some(DataType::Map(map)) => Ok(map.as_ref().clone()),
        other => Err(KernelError::generic(format!(
            "Add schema `{PARTITION_VALUES_NAME}` field is not a map: {other:?}"
        ))),
    }
}

/// Rejects the entries of an [`ManifestConverter::annotate`]d batch that the read path cannot yet
/// represent, using checks no condition expresses:
/// - a live data manifest entry with column files, which the read path cannot yet apply to the
///   leaf's entries;
/// - a selected entry that is not Parquet (compared case-insensitively);
/// - a selected entry with column files, whose updated values a plain `Add` would drop.
struct UnsupportedEntryVisitor;

impl RowVisitor for UnsupportedEntryVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            (
                vec![
                    ColumnName::new([CONTENT_TYPE]),
                    ColumnName::new([TRACKING, TRACKING_STATUS]),
                    ColumnName::new([SELECTED_COLUMN]),
                    ColumnName::new([LOCATION]),
                    ColumnName::new([FILE_FORMAT]),
                    ColumnName::new([COLUMN_FILES]),
                ],
                vec![
                    DataType::INTEGER,
                    DataType::INTEGER,
                    DataType::BOOLEAN,
                    DataType::STRING,
                    DataType::STRING,
                    ArrayType::new(ColumnFile::to_schema(), false).into(),
                ],
            )
                .into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            let location: &str = getters[3].get(row, LOCATION)?;
            let has_column_files =
                || has_column_files(getters[5].get_struct_list(row, COLUMN_FILES)?);
            if getters[2].get(row, SELECTED_COLUMN)? {
                let file_format: &str = getters[4].get(row, FILE_FORMAT)?;
                let parquet = DataFileFormat::Parquet.name();
                if !file_format.eq_ignore_ascii_case(parquet) {
                    return Err(KernelError::unsupported(format!(
                        "AMT read path only supports {parquet} data files; entry '{location}' \
                         has file format '{file_format}'"
                    )));
                }
                if has_column_files()? {
                    return Err(unsupported_modification(
                        location,
                        "non-empty",
                        COLUMN_FILES,
                    ));
                }
                continue;
            }
            let content_type = DataContentType::try_from_repr(getters[0].get(row, CONTENT_TYPE)?)?;
            let status = TrackingStatus::try_from_repr(getters[1].get(row, TRACKING_STATUS)?)?;
            if content_type == DataContentType::DataManifest
                && status.is_live()
                && has_column_files()?
            {
                return Err(KernelError::unsupported(format!(
                    "AMT read path does not yet support column files on a leaf manifest; \
                     DataManifest entry '{location}' has {COLUMN_FILES} set"
                )));
            }
        }
        Ok(())
    }
}

/// Whether `column_files` holds at least one column file: an empty list carries no column updates.
fn has_column_files(column_files: Option<StructList<'_>>) -> KernelResult<bool> {
    let Some(column_files) = column_files else {
        return Ok(false);
    };
    let mut counter = ColumnFileCounter::default();
    column_files.visit_with(&mut counter)?;
    Ok(counter.count > 0)
}

/// Counts the elements of a [`ColumnFile`] list; see [`has_column_files`].
#[derive(Default)]
struct ColumnFileCounter {
    count: usize,
}

impl RowVisitor for ColumnFileCounter {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| (vec![ColumnName::new([LOCATION])], vec![DataType::STRING]).into());
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, _: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.count += row_count;
        Ok(())
    }
}

/// Encodes each visited entry's raw `location` (see [`amt_location_to_add_path`]) into
/// [`ENCODED_PATH_HELPER`] values: the encoded path when encoding changes it, else null.
#[derive(Default)]
struct EncodedPathVisitor {
    encoded_paths: Vec<Scalar>,
}

impl RowVisitor for EncodedPathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| (vec![ColumnName::new([LOCATION])], vec![DataType::STRING]).into());
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.encoded_paths.reserve(row_count);
        for row in 0..row_count {
            let encoded_path = match amt_location_to_add_path(getters[0].get(row, LOCATION)?)? {
                Cow::Owned(path) => Some(path),
                Cow::Borrowed(_) => None,
            };
            self.encoded_paths.push(encoded_path.into());
        }
        Ok(())
    }
}

/// Collects a [`LeafRef`] for every row of a [`LeafRefProjection`] batch, in row order.
struct LeafRefVisitor<'u> {
    /// The table root relative leaf locations resolve against.
    table_root: &'u Url,
    leaves: Vec<LeafRef>,
}

impl RowVisitor for LeafRefVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        LEAF_REF_COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            let leaf = LeafRef::try_from_getters(row, getters, self.table_root)?;
            self.leaves.push(leaf);
        }
        Ok(())
    }
}

/// Visitor behind [`assign_first_row_ids`].
///
/// Errors if an entry's status is unknown, if an entry needing a `first_row_id` has a negative
/// `record_count`, or if assignment overflows `i64`.
struct LeafEntryVisitor {
    /// Next unassigned `first_row_id`.
    next_first_row_id: i64,
    /// Resolved `first_row_id` per row, in entry order.
    first_row_ids: Vec<Scalar>,
}

impl LeafEntryVisitor {
    fn new(next_first_row_id: i64) -> Self {
        Self {
            next_first_row_id,
            first_row_ids: Vec::new(),
        }
    }
}

impl RowVisitor for LeafEntryVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            (
                vec![
                    ColumnName::new([RECORD_COUNT]),
                    ColumnName::new([TRACKING, FIRST_ROW_ID]),
                    ColumnName::new([TRACKING, TRACKING_STATUS]),
                ],
                vec![DataType::LONG, DataType::LONG, DataType::INTEGER],
            )
                .into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.first_row_ids.reserve(row_count);
        for row in 0..row_count {
            let status = TrackingStatus::try_from_repr(getters[2].get(row, TRACKING_STATUS)?)?;
            // Unlike `sequence_number`, a null `first_row_id` is inherited by every live entry, so
            // an `Existing` file of an upgraded table is assigned row IDs. Assignment
            // runs before the manifest deletion vector is applied, so removing an entry
            // never shifts the IDs of later entries.
            let assigned = match getters[1].get_opt(row, FIRST_ROW_ID)? {
                // An already-materialized `first_row_id` is kept and does not consume row IDs.
                Some(existing) => Scalar::Long(existing),
                // A non-live entry never becomes an `Add`, so it is not assigned row IDs.
                None if !status.is_live() => Scalar::Null(DataType::LONG),
                None => {
                    let record_count: i64 = getters[0].get(row, RECORD_COUNT)?;
                    if record_count < 0 {
                        return Err(KernelError::generic(format!(
                            "AMT content-tree leaf entry has a negative '{RECORD_COUNT}': \
                             {record_count}"
                        )));
                    }
                    let assigned = self.next_first_row_id;
                    self.next_first_row_id =
                        assigned.checked_add(record_count).ok_or_else(|| {
                            KernelError::generic(format!(
                                "AMT content-tree '{FIRST_ROW_ID}' assignment overflowed i64 at \
                             {assigned} + {record_count}"
                            ))
                        })?;
                    Scalar::Long(assigned)
                }
            };
            self.first_row_ids.push(assigned);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::slice;

    use rstest::rstest;
    use uuid::Uuid;

    use super::*;
    use crate::actions::deletion_vector::{
        DeletionVectorDescriptor, DeletionVectorPath, DeletionVectorStorageType,
    };
    use crate::actions::deletion_vector_writer::{
        KernelDeletionVector, StreamingDeletionVectorWriter,
    };
    use crate::actions::visitors::AddVisitor;
    use crate::actions::{
        Add, LOG_ADD_SCHEMA, MAX_VALUES, MIN_VALUES, NULL_COUNT, NUM_RECORDS, TIGHT_BOUNDS,
    };
    use crate::arrow::array::{Array as _, AsArray as _, RecordBatch};
    use crate::arrow::compute::concat_batches;
    use crate::arrow::datatypes::Int64Type;
    use crate::content_tree::dv_conversion::extract_deletion_vector_content;
    use crate::content_tree::stats::{MAX_DATA_FIELD_ID, field_with_id};
    use crate::content_tree::test_utils::{
        CLUSTERING_FIELD_ID, action_paths, added_data_entry, content_stats_value_with_clustering,
        content_stats_with_clustering, data_manifest_entry, entry_batch, entry_batch_with_stats,
        mumbling_bitmap, struct_batch, test_dv_info, with_clustering_stats, with_field,
        write_manifest, write_manifest_with_stats, write_manifest_without_tags, x_full_stats,
        x_full_stats_value, x_stats, x_upper_bound_stats,
    };
    use crate::content_tree::{
        DeletionVectorInfo, LOWER_BOUND, ManifestInfo, NAN_VALUE_COUNT, NULL_VALUE_COUNT,
        UPPER_BOUND, VALUE_COUNT,
    };
    use crate::engine::arrow_conversion::TryFromArrow as _;
    use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
    use crate::engine::sync::SyncEngine;
    use crate::engine::{CountingEngine, DelegatingEngine};
    use crate::expressions::{Predicate as Pred, StructData};
    use crate::scan::state::DvInfo;
    use crate::schema::{StructType, schema, schema_ref};
    use crate::unit_test_utils::adaptive_metadata_fixtures::checkpoint_action_with_root;
    use crate::unit_test_utils::shaped_parquet::{self, ReadShape};
    use crate::unit_test_utils::{TestCancellationToken, assert_result_error_with_message};
    use crate::{Error, FileSize, ParquetFooter, ParquetHandler};

    /// The [`ReadContext`] the tests read against; [`expected_add_row`] reads its values back.
    /// Non-default values so a hard-coded `modificationTime` / `dataChange` would fail.
    fn read_ctx() -> ReadContext {
        ReadContext {
            table_root: table_root(),
            modification_time: 1234,
            data_change: false,
            stats: None,
            file_metadata: no_file_metadata(),
        }
    }

    fn no_file_metadata() -> FileMetadataRead {
        FileMetadataRead::try_new(FileMetadataFieldIds::default()).unwrap()
    }

    /// The schema of the batches [`leaf_batch`] builds: entries plus [`LEAF_ROW_INDEX_COLUMN`].
    fn leaf_schema() -> SchemaRef {
        schema_with(
            &ContentTreeNodeEntry::to_schema(),
            &schema! { not_null LEAF_ROW_INDEX_COLUMN: LONG },
        )
    }

    /// The leaf [`EntryTransform`] for batches built by [`leaf_batch`].
    fn leaf_transform(engine: &dyn Engine) -> Arc<EntryTransform> {
        let kind = ManifestKind {
            read_schema: leaf_schema(),
            ..ManifestKind::leaf(None)
        };
        Arc::new(EntryTransform::try_new(engine, &read_ctx(), kind).unwrap())
    }

    /// A leaf context under [`valid_parent`] for batches built by [`leaf_batch`].
    fn leaf_ctx(engine: &dyn Engine, removed: Predicate) -> LeafReadContext {
        try_leaf_ctx(engine, &valid_parent(), removed).unwrap()
    }

    /// A leaf context under `parent` for batches built by [`leaf_batch`].
    fn try_leaf_ctx(
        engine: &dyn Engine,
        parent: &TrackingInfo,
        removed: Predicate,
    ) -> KernelResult<LeafReadContext> {
        LeafReadContext::new(
            engine,
            &leaf_transform(engine),
            "leaf.parquet",
            parent,
            removed,
        )
    }

    /// [`entry_batch`] plus the [`LEAF_ROW_INDEX_COLUMN`] a leaf read adds, numbering the entries
    /// from `first_row_index`.
    fn leaf_batch(
        engine: &dyn Engine,
        entries: &[ContentTreeNodeEntry],
        first_row_index: i64,
    ) -> Box<dyn EngineData> {
        let row_indexes = (first_row_index..).take(entries.len()).map(Scalar::Long);
        with_row_indexes(entry_batch(engine, entries), row_indexes)
    }

    /// `batch` plus a [`LEAF_ROW_INDEX_COLUMN`] holding `row_indexes`.
    fn with_row_indexes(
        batch: Box<dyn EngineData>,
        row_indexes: impl IntoIterator<Item = Scalar>,
    ) -> Box<dyn EngineData> {
        let column =
            ArrayData::try_new(ArrayType::new(DataType::LONG, false), row_indexes).unwrap();
        let schema = schema_ref! { not_null LEAF_ROW_INDEX_COLUMN: LONG };
        batch.append_columns(schema, vec![column]).unwrap()
    }

    fn leaf_file_batch(engine: &dyn Engine, file: Scalar) -> Box<dyn EngineData> {
        let entries = entry_batch(
            engine,
            &[leaf_entry("data.parquet", 1, 10, None, None, None)],
        );
        let schema = schema_ref! {
            nullable LEAF_FILE_PATH_COLUMN: STRING,
            not_null LEAF_ROW_INDEX_COLUMN: LONG,
        };
        let columns = vec![
            ArrayData::try_new(ArrayType::new(DataType::STRING, true), [file]).unwrap(),
            ArrayData::try_new(ArrayType::new(DataType::LONG, false), [0i64]).unwrap(),
        ];
        entries.append_columns(schema, columns).unwrap()
    }

    /// Builds a root converter and runs it over a single batch.
    fn convert_root_entries_to_add_actions(
        engine: &dyn Engine,
        entries: &dyn EngineData,
        ctx: &ReadContext,
    ) -> KernelResult<Box<dyn EngineData>> {
        convert_with(&root_converter(engine, ctx), entries)
    }

    /// Converts a root `entries` batch with `converter`.
    fn convert_with(
        converter: &ManifestConverter,
        entries: &dyn EngineData,
    ) -> KernelResult<Box<dyn EngineData>> {
        let annotated = converter.annotate(entries)?;
        converter.convert(annotated.as_ref(), vec![])
    }

    /// The converter for a root manifest read with `ctx`.
    fn root_converter(engine: &dyn Engine, ctx: &ReadContext) -> ManifestConverter {
        let kind = ManifestKind::root(ctx.content_stats());
        let transform = Arc::new(EntryTransform::try_new(engine, ctx, kind).unwrap());
        ManifestConverter::try_new(engine, transform, ManifestColumns::none()).unwrap()
    }

    /// Runs the read path over `entries`.
    fn convert(entries: &[ContentTreeNodeEntry]) -> KernelResult<Box<dyn EngineData>> {
        let engine = SyncEngine::new();
        convert_root_entries_to_add_actions(
            &engine,
            entry_batch(&engine, entries).as_ref(),
            &read_ctx(),
        )
    }

    /// Runs the read path over `entries` and returns how many `Add` actions it produced.
    fn add_count(entries: &[ContentTreeNodeEntry]) -> usize {
        convert(entries).unwrap().len()
    }

    /// Runs the read path over a single already-encoded entry row.
    fn convert_struct(entry: StructData) -> KernelResult<Box<dyn EngineData>> {
        let engine = SyncEngine::new();
        convert_root_entries_to_add_actions(
            &engine,
            struct_batch(&engine, &[entry]).as_ref(),
            &read_ctx(),
        )
    }

    /// A column file descriptor for tests that attach one to an entry.
    fn test_column_file() -> ColumnFile {
        ColumnFile {
            location: "cols.parquet".to_string(),
            field_ids: vec![1],
            file_format: DataFileFormat::Parquet,
            file_size_in_bytes: 1,
            key_metadata: None,
        }
    }

    /// A leaf entry rejected for its column files after its row IDs are assigned.
    fn leaf_entry_with_column_files() -> ContentTreeNodeEntry {
        let mut entry = leaf_entry("a.parquet", 1, 10, None, None, None);
        entry.column_files = Some(vec![test_column_file()]);
        entry
    }

    /// The expected `add` struct for one surviving entry, mirroring
    /// [`build_entry_to_add_expression`]. Its `clusteringProvider` is null.
    fn expected_add(path: &str, size: i64, base_row_id: i64, commit_version: i64) -> StructData {
        StructData::try_new(
            Add::schema_ref().clone(),
            vec![
                Scalar::from(path),
                Scalar::Map(
                    MapData::try_new(
                        partition_values_map_type().unwrap(),
                        Vec::<(Scalar, Scalar)>::new(),
                    )
                    .unwrap(),
                ),
                Scalar::Long(size),
                Scalar::Long(read_ctx().modification_time),
                Scalar::Boolean(read_ctx().data_change),
                null_of("stats"),
                null_of("tags"),
                null_of("deletionVector"),
                Scalar::Long(base_row_id),
                Scalar::Long(commit_version),
                null_of("clusteringProvider"),
                null_of("backReference"),
            ],
        )
        .unwrap()
    }

    /// The expected `{ add: Add }` row for one surviving entry; see [`expected_add`].
    fn expected_add_row(
        path: &str,
        size: i64,
        base_row_id: i64,
        commit_version: i64,
    ) -> Vec<Scalar> {
        vec![Scalar::Struct(expected_add(
            path,
            size,
            base_row_id,
            commit_version,
        ))]
    }

    /// A typed null [`Scalar`] for the named `Add` field, so expected values match the schema types
    /// the transform's null fall-through produces.
    fn null_of(field: &str) -> Scalar {
        Scalar::Null(ADD_SCHEMA.field(field).unwrap().data_type().clone())
    }

    fn expected_batch(engine: &dyn Engine, rows: &[Vec<Scalar>]) -> Box<dyn EngineData> {
        engine
            .evaluation_handler()
            .create_many(LOG_ADD_SCHEMA.clone(), rows.to_vec())
            .unwrap()
    }

    /// Collects the leaf references of root entry `batches`.
    fn collect_leaf_refs(
        engine: &dyn Engine,
        batches: impl IntoIterator<Item = Box<dyn EngineData>>,
    ) -> KernelResult<Vec<LeafRef>> {
        let schema = ManifestKind::root(None).read_schema;
        let projection = LeafRefProjection::try_new(engine, &schema, &table_root(), None)?;
        let mut leaves = Vec::new();
        for batch in batches {
            leaves.extend(projection.leaf_refs(batch)?);
        }
        Ok(leaves)
    }

    /// [`collect_leaf_refs`] over one root entry batch per slice of `batches`.
    fn collect_entry_leaf_refs(batches: &[&[ContentTreeNodeEntry]]) -> KernelResult<Vec<LeafRef>> {
        let engine = SyncEngine::new();
        collect_leaf_refs(
            &engine,
            batches.iter().map(|entries| entry_batch(&engine, entries)),
        )
    }

    #[rstest]
    #[case::relative("metadata/leaf 1.parquet", "memory:///table/metadata/leaf%201.parquet")]
    #[case::absolute("s3://bucket/leaf 1.parquet", "s3://bucket/leaf%201.parquet")]
    fn leaf_ref_resolves_location_against_table_root(
        #[case] location: &str,
        #[case] expected: &str,
    ) {
        let entry = data_manifest_entry(location, 42, TrackingStatus::Existing);
        let leaves = collect_entry_leaf_refs(&[&[entry]]).unwrap();
        assert_eq!(leaves[0].file_meta.location.as_str(), expected);
        assert_eq!(leaves[0].file_meta.size, 42);
    }

    #[rstest]
    #[case::no_dv(None)]
    #[case::empty_dv(Some(vec![]))]
    #[case::dv(Some(vec![2, 17, 300]))]
    fn leaf_ref_carries_parent_fields(#[case] dv_positions: Option<Vec<u32>>) {
        let dv = dv_positions.as_deref().map(mumbling_bitmap);
        let expected_removed = match &dv {
            Some(dv) => manifest_dv_removed(dv.clone()).unwrap(),
            None => Predicate::FALSE,
        };
        let mut entry = data_manifest_entry("leaf.parquet", 1, TrackingStatus::Existing);
        entry.manifest_info = Some(ManifestInfo {
            format_version: 9,
            dv,
            ..Default::default()
        });
        let leaf = collect_entry_leaf_refs(&[&[entry.clone()]])
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(leaf.parent_info, entry.tracking);
        assert_eq!(leaf.removed, expected_removed);
        assert_eq!(leaf.format_version, 9);
    }

    #[test]
    fn leaf_ref_rejects_wrong_getter_count() {
        assert_result_error_with_message(
            LeafRef::try_from_getters(0, &[], &table_root()),
            "AMT leaf reference getters, got 0",
        );
    }

    #[test]
    fn collect_leaf_refs_returns_live_data_manifests_in_order_across_batches() {
        let first = [
            added_data_entry("data.parquet", 1, 1, 0, 0),
            data_manifest_entry("added.parquet", 10, TrackingStatus::Added),
            data_manifest_entry("deleted.parquet", 2, TrackingStatus::Deleted),
        ];
        let second = [
            data_manifest_entry("existing.parquet", 30, TrackingStatus::Existing),
            data_manifest_entry("replaced.parquet", 40, TrackingStatus::Replaced),
            data_manifest_entry("modified.parquet", 50, TrackingStatus::Modified),
        ];
        let expected: Vec<_> = [&first[1], &second[0], &second[2]]
            .iter()
            .map(|e| {
                let location = format!("memory:///table/{}", e.location);
                (location, e.file_size_in_bytes as u64, e.tracking.clone())
            })
            .collect();

        let leaves: Vec<_> = collect_entry_leaf_refs(&[&first, &[], &second])
            .unwrap()
            .into_iter()
            .map(|l| {
                (
                    l.file_meta.location.to_string(),
                    l.file_meta.size,
                    l.parent_info,
                )
            })
            .collect();
        assert_eq!(leaves, expected);
    }

    #[rstest]
    #[case::unparseable_location(
        &[LOCATION],
        Scalar::from("s3://bucket:port/leaf.parquet"),
        "Failed to parse absolute AMT location \"s3://bucket:port/leaf.parquet\""
    )]
    #[case::unresolvable_location(
        &[LOCATION],
        Scalar::from("s3://bucket/a/../leaf.parquet"),
        "s3://bucket/a/../leaf.parquet"
    )]
    #[case::negative_size(
        &[FILE_SIZE_IN_BYTES],
        Scalar::Long(-1),
        "AMT leaf manifest 'leaf.parquet' size -1"
    )]
    fn collect_leaf_refs_rejects_malformed_entry(
        #[case] path: &[&str],
        #[case] value: Scalar,
        #[case] message: &str,
    ) {
        let engine = SyncEngine::new();
        let entry = data_manifest_entry("leaf.parquet", 1, TrackingStatus::Existing);
        let batch = struct_batch(&engine, &[with_field(&entry.into(), path, value)]);
        assert_result_error_with_message(collect_leaf_refs(&engine, [batch]), message);
    }

    #[rstest]
    fn collect_leaf_refs_ignores_malformed_non_leaf_entry(
        #[values(
            data_manifest_entry("leaf.parquet", 1, TrackingStatus::Deleted),
            added_data_entry("a.parquet", 1, 1, 0, 0)
        )]
        entry: ContentTreeNodeEntry,
        #[values(
            (&[LOCATION][..], Scalar::from("s3://bucket/a/../leaf.parquet")),
            (&[FILE_SIZE_IN_BYTES][..], Scalar::Long(-1))
        )]
        malformed: (&[&str], Scalar),
    ) {
        let engine = SyncEngine::new();
        let (path, value) = malformed;
        let batch = struct_batch(&engine, &[with_field(&entry.into(), path, value)]);
        assert!(collect_leaf_refs(&engine, [batch]).unwrap().is_empty());
    }

    // === Manifest read schemas ===

    #[rstest]
    fn manifest_read_schema_adds_content_stats_and_leaf_metadata_columns(
        #[values(false, true)] with_stats: bool,
    ) {
        let content_stats = with_stats.then(x_upper_bound_stats);
        let root = ContentTreeNodeEntry::to_schema_with_content_stats(content_stats.clone());
        assert_eq!(*ManifestKind::root(content_stats.clone()).read_schema, root);
        let leaf_read_schema = ManifestKind::leaf(content_stats).read_schema;
        let leaf: Vec<_> = leaf_read_schema.fields().collect();
        let (entries, metadata) = leaf.split_at(leaf.len() - 2);
        assert_eq!(entries, root.fields().collect::<Vec<_>>());
        let specs: Vec<_> = metadata
            .iter()
            .map(|f| f.get_metadata_column_spec())
            .collect();
        assert_eq!(
            specs,
            [
                Some(MetadataColumnSpec::FilePath),
                Some(MetadataColumnSpec::RowIndex)
            ]
        );
    }

    #[test]
    fn leaf_read_schema_reads_file_and_row_index() {
        let engine = SyncEngine::in_memory();
        let location = Url::parse("memory:///table/metadata/leaf.parquet").unwrap();
        let entries = [
            added_data_entry("a.parquet", 1, 1, 0, 0),
            added_data_entry("b.parquet", 1, 1, 1, 0),
        ];
        let file = write_manifest(&engine, location.clone(), &entries);
        let batches: Vec<RecordBatch> = engine
            .parquet_handler()
            .read_parquet_files(
                slice::from_ref(&file),
                ManifestKind::leaf(None).read_schema,
                None,
            )
            .unwrap()
            .map(|batch| batch.unwrap().try_into_record_batch().unwrap())
            .collect();
        let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
        let column = |name: &str| batch.column_by_name(name).unwrap().clone();
        let files: Vec<_> = column(LEAF_FILE_PATH_COLUMN)
            .as_string::<i32>()
            .iter()
            .map(|file| file.unwrap().to_owned())
            .collect();
        assert_eq!(files, vec![location.to_string(); 2]);
        let rows = column(LEAF_ROW_INDEX_COLUMN);
        assert_eq!(rows.as_primitive::<Int64Type>().values(), &[0, 1]);
    }

    // === Content-tree read ===

    const TABLE_ROOT: &str = "memory:///table/";
    const ROOT_PATH: &str = "metadata/root.parquet";

    fn table_root() -> Url {
        Url::parse(TABLE_ROOT).unwrap()
    }

    struct NonEmptyParquetHandler(Arc<dyn ParquetHandler>);

    impl ParquetHandler for NonEmptyParquetHandler {
        fn read_parquet_files(
            &self,
            files: &[FileMeta],
            schema: SchemaRef,
            predicate: Option<PredicateRef>,
        ) -> KernelResult<FileDataReadResultIterator> {
            require!(
                !files.is_empty(),
                KernelError::internal_error("read of no files requested")
            );
            self.0.read_parquet_files(files, schema, predicate)
        }

        fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
            self.0.read_parquet_footer(file)
        }

        fn write_parquet_file(
            &self,
            location: Url,
            data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
        ) -> KernelResult<FileSize> {
            self.0.write_parquet_file(location, data)
        }
    }

    /// An in-memory engine whose parquet reads are reshaped per `shape`.
    fn shaped_engine(shape: ReadShape) -> DelegatingEngine {
        let shaped = shaped_parquet::engine(Arc::new(SyncEngine::in_memory()), shape);
        let parquet = Arc::new(NonEmptyParquetHandler(shaped.parquet_handler()));
        DelegatingEngine::new(Arc::new(shaped)).with_parquet_handler(parquet)
    }

    /// Writes `entries` as the root manifest and returns a checkpoint action referencing it.
    fn write_root(engine: &dyn Engine, entries: &[ContentTreeNodeEntry]) -> CheckpointAction {
        let root = write_manifest(engine, table_root().join(ROOT_PATH).unwrap(), entries);
        checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap()
    }

    /// Writes `entries` as the leaf manifest at `path` and returns a live root `DataManifest`
    /// entry referencing it, with the given parent `sequence_number` and `first_row_id`.
    fn write_leaf(
        engine: &dyn Engine,
        path: &str,
        entries: &[ContentTreeNodeEntry],
        sequence_number: i64,
        first_row_id: i64,
    ) -> ContentTreeNodeEntry {
        let leaf = write_manifest(engine, table_root().join(path).unwrap(), entries);
        let mut entry = data_manifest_entry(path, leaf.size as i64, TrackingStatus::Added);
        entry.tracking = parent_tracking(
            Some(1),
            Some(sequence_number),
            Some(sequence_number),
            Some(first_row_id),
        );
        entry
    }

    /// Reads `checkpoint`'s content tree, returning its `Add` batches.
    fn read_tree(engine: &dyn Engine, checkpoint: &CheckpointAction) -> Result<Vec<RecordBatch>> {
        read_tree_with(engine, checkpoint, &read_ctx())
    }

    /// Like [`read_tree`], reading against `ctx`.
    fn read_tree_with(
        engine: &dyn Engine,
        checkpoint: &CheckpointAction,
        ctx: &ReadContext,
    ) -> Result<Vec<RecordBatch>> {
        Ok(read_add_actions_from_amt(engine, checkpoint, ctx, None)?
            .map(|batch| batch?.try_into_record_batch())
            .collect::<KernelResult<_>>()?)
    }

    /// The expected `Add` batch for `rows` of `(path, size, baseRowId, defaultRowCommitVersion)`.
    fn expected_adds(engine: &dyn Engine, rows: &[(&str, i64, i64, i64)]) -> RecordBatch {
        let rows: Vec<_> = rows
            .iter()
            .map(|&(path, size, base_row_id, version)| {
                expected_add_row(path, size, base_row_id, version)
            })
            .collect();
        expected_batch(engine, &rows)
            .try_into_record_batch()
            .unwrap()
    }

    #[test]
    fn read_add_actions_from_amt_reads_root_data_entries() {
        let engine = SyncEngine::in_memory();
        let deleted = with_status(
            added_data_entry("deleted.parquet", 1, 1, 0, 0),
            TrackingStatus::Deleted,
        );
        let checkpoint = write_root(
            &engine,
            &[
                added_data_entry("a.parquet", 100, 10, 0, 5),
                deleted,
                added_data_entry("b.parquet", 200, 20, 10, 5),
            ],
        );

        let actual = read_tree(&engine, &checkpoint).unwrap();
        let expected = expected_adds(
            &engine,
            &[("a.parquet", 100, 0, 5), ("b.parquet", 200, 10, 5)],
        );
        assert_eq!(actual, vec![expected]);
    }

    /// Requested Delta stats are read from the root and leaf manifests' `content_stats`, keyed by
    /// the field IDs of the checkpoint's own schema, and emitted as `Add.stats_parsed`. A mapped
    /// `clusteringProvider` is restored from its `content_stats` entry.
    #[rstest]
    fn read_add_actions_from_amt_emits_requested_stats_and_clustering_provider(
        #[values(false, true)] with_stats: bool,
        #[values(false, true)] with_clustering: bool,
    ) {
        // GIVEN: a root and a leaf manifest whose entries record full stats for a LONG column with
        // field ID 1, which the checkpoint's schema (see `checkpoint_action_with_root`) maps to
        // `id`, physically `phys_id`. With `with_clustering` set, they also record the
        // `clusteringProvider` stats struct.
        let engine = SyncEngine::in_memory();
        let (stats_type, stats_value) = if with_clustering {
            (
                content_stats_with_clustering(),
                content_stats_value_with_clustering(Scalar::from(LIQUID)),
            )
        } else {
            (x_full_stats(), x_full_stats_value())
        };
        let write = |path: &str, entries: &[ContentTreeNodeEntry]| {
            let location = table_root().join(path).unwrap();
            let stats = entries.iter().map(|_| stats_value.clone()).collect();
            write_manifest_with_stats(&engine, location, entries, &stats_type, stats)
        };
        let leaf_path = "metadata/leaf.parquet";
        let leaf_file = write(
            leaf_path,
            &[leaf_entry("a.parquet", 100, 10, None, None, None)],
        );
        let mut leaf = data_manifest_entry(leaf_path, leaf_file.size as i64, TrackingStatus::Added);
        leaf.tracking = parent_tracking(Some(1), Some(5), Some(5), Some(1000));
        let root = write(
            ROOT_PATH,
            &[added_data_entry("root.parquet", 50, 1, 600, 4), leaf],
        );
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap();
        let phys_id = StructType::new_unchecked([StructField::nullable("phys_id", DataType::LONG)]);
        let stats_schema = StructType::new_unchecked([
            StructField::nullable(NUM_RECORDS, DataType::LONG),
            StructField::nullable(NULL_COUNT, phys_id.clone()),
            StructField::nullable(MIN_VALUES, phys_id.clone()),
            StructField::nullable(MAX_VALUES, phys_id),
            StructField::nullable(TIGHT_BOUNDS, DataType::BOOLEAN),
        ]);
        let request = AmtStatsRequest::new(&stats_schema, None, &HashSet::new());

        // WHEN: reading the tree.
        let ctx = ReadContext {
            stats: with_stats.then(|| StatsRead::try_new(&checkpoint, &request).unwrap()),
            file_metadata: if with_clustering {
                clustering_mapping()
            } else {
                no_file_metadata()
            },
            ..read_ctx()
        };
        let actual = read_tree_with(&engine, &checkpoint, &ctx).unwrap();

        // THEN: each Add has `stats_parsed` only when `with_stats` is set, with `id` over `[1, 9]`
        // and no nulls in every file. `clusteringProvider` is `liquid` when `with_clustering` is
        // set, else null.
        let expected_adds = |(path, size, base_row_id, version, num_records)| {
            let add = expected_add(path, size, base_row_id, version);
            let add = if with_clustering {
                with_field(&add, &[CLUSTERING_PROVIDER_NAME], Scalar::from(LIQUID))
            } else {
                add
            };
            let add = if with_stats {
                let phys_id = |value: i64| {
                    let field = StructField::nullable("phys_id", DataType::LONG);
                    Scalar::Struct(
                        StructData::try_new(schema_ref! { (field) }, vec![value.into()]).unwrap(),
                    )
                };
                let values = vec![
                    Scalar::Long(num_records),
                    phys_id(0),
                    phys_id(1),
                    phys_id(9),
                    Scalar::Boolean(false),
                ];
                let stats = StructData::try_new(schema_ref! { ..(stats_schema.fields()) }, values);
                let field = StructField::nullable(STATS_PARSED, stats_schema.clone());
                StructData::try_new(
                    schema_ref! { ..(add.fields()), (field) },
                    add.values()
                        .iter()
                        .cloned()
                        .chain([stats.unwrap().into()])
                        .collect(),
                )
                .unwrap()
            } else {
                add
            };
            engine
                .evaluation_handler()
                .create_many(ctx.add_schema(), vec![vec![Scalar::Struct(add)]])
                .unwrap()
                .try_into_record_batch()
                .unwrap()
        };
        let expected = vec![
            expected_adds(("root.parquet", 50, 600, 4, 1)),
            expected_adds(("a.parquet", 100, 1000, 5, 10)),
        ];
        assert_eq!(actual, expected);
    }

    const LIQUID: &str = "liquid";

    fn clustering_mapping() -> FileMetadataRead {
        FileMetadataRead::try_new(FileMetadataFieldIds {
            clustering_provider: Some(CLUSTERING_FIELD_ID),
        })
        .unwrap()
    }

    #[test]
    fn file_metadata_read_rejects_non_data_field_id() {
        let ids = FileMetadataFieldIds {
            clustering_provider: Some(-1),
        };
        assert_result_error_with_message(
            FileMetadataRead::try_new(ids),
            "fileMetadataFieldIds.clusteringProvider must be a data field ID, found -1",
        );
    }

    #[test]
    fn file_metadata_read_accepts_largest_data_field_id() {
        let ids = FileMetadataFieldIds {
            clustering_provider: Some(MAX_DATA_FIELD_ID),
        };
        assert!(FileMetadataRead::try_new(ids).is_ok());
    }

    /// A mapped `clusteringProvider` reads as null when the entry has no value for it. That holds
    /// when the stats struct is absent from the file, its `lower_bound` is null, or the whole
    /// `content_stats` is null.
    #[rstest]
    #[case::struct_absent_from_file(x_full_stats(), x_full_stats_value())]
    #[case::null_lower_bound(
        content_stats_with_clustering(),
        content_stats_value_with_clustering(Scalar::Null(DataType::STRING))
    )]
    #[case::null_content_stats(
        content_stats_with_clustering(),
        Scalar::Null(DataType::from(content_stats_with_clustering()))
    )]
    fn read_add_actions_from_amt_reads_null_clustering_provider(
        #[case] content_stats: StructType,
        #[case] stats: Scalar,
    ) {
        let engine = SyncEngine::in_memory();
        let root = write_manifest_with_stats(
            &engine,
            table_root().join(ROOT_PATH).unwrap(),
            &[added_data_entry("a.parquet", 100, 10, 0, 5)],
            &content_stats,
            vec![stats],
        );
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap();
        let ctx = ReadContext {
            file_metadata: clustering_mapping(),
            ..read_ctx()
        };

        let actual = read_tree_with(&engine, &checkpoint, &ctx).unwrap();
        assert_eq!(
            actual,
            vec![expected_adds(&engine, &[("a.parquet", 100, 0, 5)])]
        );
    }

    /// A live entry's deletion vector reaches its `Add` as a descriptor for the writer's DV file:
    /// `r` with the raw path when the content tree stores its location relative, else `p`. The
    /// deleted rows read back through it, and a DV-less entry in the same batch keeps a null
    /// `Add.deletionVector`. A `Modified` entry also carries the `modified_snapshot_id` of the DV
    /// change.
    #[rstest]
    fn read_add_actions_from_amt_carries_deletion_vector_into_add(
        #[values(false, true)] in_leaf: bool,
        #[values(TrackingStatus::Added, TrackingStatus::Modified)] status: TrackingStatus,
        #[values(false, true)] absolute_location: bool,
    ) {
        let engine = SyncEngine::in_memory();
        let dv_path = DeletionVectorPath::new_with_uuid(table_root(), "ab".into(), Uuid::nil());
        let mut buffer = Vec::new();
        let mut writer = StreamingDeletionVectorWriter::new(&mut buffer);
        let mut deleted_rows = KernelDeletionVector::new();
        deleted_rows.add_deleted_row_indexes([1, 5, 10]);
        let written = writer.write_deletion_vector(deleted_rows).unwrap();
        writer.finalize().unwrap();
        let dv_url = dv_path.absolute_path().unwrap();
        engine
            .storage_handler()
            .put(&dv_url, buffer.into(), false)
            .unwrap();

        let (mut entry, no_dv_entry) = if in_leaf {
            (
                leaf_entry("a.parquet", 100, 20, Some(1), Some(5), Some(0)),
                leaf_entry("b.parquet", 100, 20, Some(1), Some(5), Some(20)),
            )
        } else {
            (
                added_data_entry("a.parquet", 100, 20, 0, 5),
                added_data_entry("b.parquet", 100, 20, 20, 5),
            )
        };
        entry.tracking.status = status;
        if status == TrackingStatus::Modified {
            entry.tracking.modified_snapshot_id = Some(2);
        }
        let descriptor = written.to_descriptor(&dv_path);
        let mut dv_info = extract_deletion_vector_content(&descriptor).unwrap();
        if absolute_location {
            dv_info.location = dv_url.to_string();
        }
        entry.deletion_vector = Some(dv_info);
        let entries = [entry, no_dv_entry];
        let checkpoint = if in_leaf {
            let leaf = write_leaf(&engine, "metadata/leaf.parquet", &entries, 5, 0);
            write_root(&engine, &[leaf])
        } else {
            write_root(&engine, &entries)
        };

        let mut adds = AddVisitor::default();
        for batch in read_tree(&engine, &checkpoint).unwrap() {
            adds.visit_rows_of(&ArrowEngineData::new(batch)).unwrap();
        }
        let [add, no_dv_add] = adds.adds.as_slice() else {
            panic!("expected two Adds, got {:?}", adds.adds);
        };
        assert_eq!(no_dv_add.deletion_vector, None);
        let dv = add.deletion_vector.clone().unwrap();
        let expected = if absolute_location {
            DeletionVectorDescriptor {
                storage_type: DeletionVectorStorageType::PersistedAbsolute,
                path_or_inline_dv: dv_url.to_string(),
                ..descriptor
            }
        } else {
            DeletionVectorDescriptor {
                storage_type: DeletionVectorStorageType::PersistedUnencodedRelative,
                path_or_inline_dv: descriptor.relative_path().unwrap(),
                ..descriptor
            }
        };
        assert_eq!(dv, expected);
        let row_indexes = DvInfo::from(dv)
            .get_row_indexes(&engine, &table_root())
            .unwrap();
        assert_eq!(row_indexes, Some(vec![1, 5, 10]));
    }

    /// A root or leaf entry's `tags` are carried into `Add.tags`, including null tag values.
    #[rstest]
    fn read_add_actions_from_amt_carries_tags_into_add(#[values(false, true)] in_leaf: bool) {
        let engine = SyncEngine::in_memory();
        let tags = [
            Some(HashMap::from([
                (
                    "INSERTION_TIME".to_string(),
                    Some("1795008428560000".to_string()),
                ),
                ("NULL_VALUED".to_string(), None),
            ])),
            Some(HashMap::new()),
            None,
        ];
        let entries: Vec<_> = tags
            .iter()
            .zip(0..)
            .map(|(tags, i)| {
                let path = format!("{i}.parquet");
                let mut entry = if in_leaf {
                    leaf_entry(&path, 100, 10, Some(1), Some(5), Some(10 * i))
                } else {
                    added_data_entry(&path, 100, 10, 10 * i, 5)
                };
                entry.tags = tags.clone();
                entry
            })
            .collect();
        let checkpoint = if in_leaf {
            let leaf = write_leaf(&engine, "metadata/leaf.parquet", &entries, 5, 0);
            write_root(&engine, &[leaf])
        } else {
            write_root(&engine, &entries)
        };

        let batches = read_tree(&engine, &checkpoint).unwrap();
        let actual: Vec<_> = batches.iter().flat_map(add_tags).collect();
        assert_eq!(actual, tags);
    }

    #[test]
    fn read_add_actions_from_amt_reads_missing_tags_column_as_null_tags() {
        let engine = SyncEngine::in_memory();
        let location = table_root().join(ROOT_PATH).unwrap();
        let entries = [added_data_entry("a.parquet", 100, 10, 0, 5)];
        let root = write_manifest_without_tags(&engine, location, &entries);
        let footer = engine.parquet_handler().read_parquet_footer(&root).unwrap();
        assert!(footer.schema.field(TAGS).is_none());
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap();

        let actual = read_tree(&engine, &checkpoint).unwrap();
        let expected = expected_adds(&engine, &[("a.parquet", 100, 0, 5)]);
        assert_eq!(actual, vec![expected]);
    }

    /// The `add.tags` of each row of `batch`.
    fn add_tags(batch: &RecordBatch) -> Vec<Option<HashMap<String, Option<String>>>> {
        let tags = batch
            .column_by_name(ADD_NAME)
            .unwrap()
            .as_struct()
            .column_by_name(TAGS_NAME)
            .unwrap()
            .as_map();
        (0..tags.len())
            .map(|row| {
                tags.is_valid(row).then(|| {
                    let entries = tags.value(row);
                    let keys = entries.column(0).as_string::<i32>();
                    let values = entries.column(1).as_string::<i32>();
                    keys.iter()
                        .zip(values)
                        .map(|(key, value)| (key.unwrap().to_string(), value.map(str::to_string)))
                        .collect()
                })
            })
            .collect()
    }

    #[rstest]
    #[case::no_leaves(&[], 18)]
    #[case::one_leaf(&[5], 34)]
    #[case::three_leaves(&[5, 17, 900], 36)]
    fn read_add_actions_from_amt_shares_leaf_evaluators_except_markers(
        #[case] sequences: &[i64],
        #[case] expected_count: u64,
    ) {
        // GIVEN: leaves with distinct inherited sequence numbers and deletion vectors.
        let inner = Arc::new(SyncEngine::in_memory());
        let leaves: Vec<_> = sequences
            .iter()
            .enumerate()
            .map(|(i, &sequence)| {
                let leaf = write_leaf(
                    inner.as_ref(),
                    &format!("metadata/leaf{i}.parquet"),
                    &[leaf_entry(
                        &format!("data{i}.parquet"),
                        1,
                        1,
                        None,
                        None,
                        None,
                    )],
                    sequence,
                    i as i64,
                );
                match i {
                    1 => with_manifest_dv(leaf, &[0]),
                    2 => with_manifest_dv(leaf, &[1]),
                    _ => leaf,
                }
            })
            .collect();
        let checkpoint = write_root(inner.as_ref(), &leaves);
        let engine = CountingEngine::new(inner.clone());

        // WHEN: the tree is read without requesting stats.
        let actual = read_tree(&engine, &checkpoint).unwrap();

        // THEN: root evaluators and shared leaf evaluators are built once, plus one marker per
        // leaf.
        assert_eq!(engine.evaluation.op_count(), expected_count);
        let rows: Vec<_> = sequences
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != 1)
            .map(|(i, &sequence)| {
                expected_add_row(&format!("data{i}.parquet"), 1, i as i64, sequence)
            })
            .collect();
        let expected = expected_batch(inner.as_ref(), &rows)
            .try_into_record_batch()
            .unwrap();
        assert_eq!(
            concat_batches(&expected.schema(), &actual).unwrap(),
            expected
        );
    }

    #[rstest]
    fn read_add_actions_from_amt_reads_all_live_leaves(
        #[values(ReadShape::AsIs, ReadShape::Split)] shape: ReadShape,
    ) {
        let engine = shaped_engine(shape);
        // Entries with an explicit `first_row_id` keep it and consume no assigned IDs.
        let existing = |path, first_row_id, sequence_number| {
            with_status(
                leaf_entry(
                    path,
                    1,
                    1,
                    Some(1),
                    Some(sequence_number),
                    Some(first_row_id),
                ),
                TrackingStatus::Existing,
            )
        };
        let leaf1 = write_leaf(
            &engine,
            "metadata/leaf1.parquet",
            &[
                leaf_entry("a.parquet", 100, 10, None, None, None),
                existing("e.parquet", 4000, 3),
                leaf_entry("b.parquet", 200, 20, None, None, None),
                leaf_entry("d.parquet", 400, 30, None, None, None),
            ],
            5,
            1000,
        );
        // A deletion vector on an empty leaf removes nothing.
        let empty_leaf = with_manifest_dv(
            write_leaf(&engine, "metadata/empty.parquet", &[], 6, 5000),
            &[0],
        );
        let mut leaf3 = write_leaf(
            &engine,
            "metadata/leaf3.parquet",
            &[
                leaf_entry("c.parquet", 300, 5, None, None, None),
                existing("f.parquet", 2000, 2),
            ],
            7,
            9000,
        );
        // An empty `column_files` list carries no column updates, so the leaf still reads.
        leaf3.column_files = Some(vec![]);
        // Non-live leaves are never read, so their files need not exist.
        let deleted = data_manifest_entry("metadata/gone.parquet", 1, TrackingStatus::Deleted);
        let replaced =
            data_manifest_entry("metadata/replaced.parquet", 1, TrackingStatus::Replaced);
        let checkpoint = write_root(
            &engine,
            &[
                added_data_entry("root.parquet", 50, 1, 600, 4),
                leaf1,
                deleted,
                empty_leaf,
                replaced,
                leaf3,
            ],
        );

        let actual = read_tree(&engine, &checkpoint).unwrap();
        // Null leaf `first_row_id` values are assigned from their parent's, and null sequence
        // numbers inherit the parent's, across batches.
        let expected = expected_adds(
            &engine,
            &[
                ("root.parquet", 50, 600, 4),
                ("a.parquet", 100, 1000, 5),
                ("e.parquet", 1, 4000, 3),
                ("b.parquet", 200, 1010, 5),
                ("d.parquet", 400, 1030, 5),
                ("c.parquet", 300, 9000, 7),
                ("f.parquet", 1, 2000, 2),
            ],
        );
        assert_eq!(
            concat_batches(&expected.schema(), &actual).unwrap(),
            expected
        );
    }

    #[rstest]
    #[case::reversed(
        ReadShape::Reverse,
        &["b1.parquet", "b2.parquet", "a0.parquet", "a2.parquet"]
    )]
    #[case::interleaved(
        ReadShape::Interleave,
        &["a0.parquet", "b1.parquet", "a2.parquet", "b2.parquet"]
    )]
    fn leaf_actions_handle_unordered_batches_with_manifest_dvs(
        #[case] shape: ReadShape,
        #[case] expected_order: &[&str],
    ) {
        // GIVEN: two seeded leaves (`a` with base row ID 1000 and DV removing index 1; `b` with
        // base row ID 9000 and DV removing index 0) plus an empty leaf in between. The DVs also
        // contain positions past the ends of `a` and the empty leaf, which remove nothing.
        let engine = shaped_engine(shape);
        let a = write_leaf(
            &engine,
            "metadata/a.parquet",
            &[
                leaf_entry("a0.parquet", 100, 10, None, None, None),
                leaf_entry("a1.parquet", 200, 20, None, None, None),
                leaf_entry("a2.parquet", 300, 30, None, None, None),
            ],
            5,
            1000,
        );
        let empty = write_leaf(&engine, "metadata/empty.parquet", &[], 6, 5000);
        let b = write_leaf(
            &engine,
            "metadata/b.parquet",
            &[
                leaf_entry("b0.parquet", 400, 4, None, None, None),
                leaf_entry("b1.parquet", 500, 5, None, None, None),
                leaf_entry("b2.parquet", 600, 6, None, None, None),
            ],
            7,
            9000,
        );
        let checkpoint = write_root(
            &engine,
            &[
                with_manifest_dv(a, &[1, 3]),
                with_manifest_dv(empty, &[0]),
                with_manifest_dv(b, &[0]),
            ],
        );

        // WHEN: the tree is read through a reversing or interleaving Parquet handler.
        let actual = read_tree(&engine, &checkpoint).unwrap();

        // THEN: actions arrive in the shaped order, and DV-removed entries (`a1`, `b0`) are
        // dropped while still advancing `firstRowId` within their own leaf (`a2` at 1000+10+20,
        // `b1` at 9000+4, `b2` at 9004+5).
        let order: Vec<_> = actual
            .iter()
            .flat_map(|batch| action_paths(batch, ADD_NAME))
            .collect();
        assert_eq!(order, expected_order);

        let mut rows: Vec<_> = actual
            .iter()
            .flat_map(|batch| (0..batch.num_rows()).map(|i| batch.slice(i, 1)))
            .collect();
        rows.sort_by_key(|row| action_paths(row, ADD_NAME)[0].clone());
        let expected = [
            ("a0.parquet", 100, 1000, 5),
            ("a2.parquet", 300, 1030, 5),
            ("b1.parquet", 500, 9004, 7),
            ("b2.parquet", 600, 9009, 7),
        ]
        .map(|row| expected_adds(&engine, &[row]));
        assert_eq!(rows, expected);
    }

    #[rstest]
    #[case::unexpected_file(
        Scalar::from("memory:///table/other.parquet"),
        "batch from 'memory:///table/other.parquet' matches no remaining leaf manifest"
    )]
    #[case::null_file(Scalar::Null(DataType::STRING), "batch has no `_file` value")]
    fn leaf_actions_rejects_batch_without_matching_file(
        #[case] file: Scalar,
        #[case] message: &str,
    ) {
        let engine = SyncEngine::new();
        let leaf = "memory:///table/leaf.parquet".to_string();
        let context = leaf_ctx(&engine, Predicate::FALSE);
        let mut actions = LeafToAddActions {
            pending: HashMap::from([(leaf, context)]),
            batches: None,
        };
        let schema = Arc::new(StructType::new_unchecked([StructField::nullable(
            LEAF_FILE_PATH_COLUMN,
            DataType::STRING,
        )]));
        let batch = engine
            .evaluation_handler()
            .create_many(schema, vec![vec![file]])
            .unwrap();
        assert_result_error_with_message(actions.convert_to_add_actions(batch.as_ref()), message);
    }

    #[rstest]
    #[case::unknown_file(Some(Scalar::from("memory:///table/unknown.parquet")), false)]
    #[case::null_file(Some(Scalar::Null(DataType::STRING)), false)]
    #[case::read_error(None, false)]
    #[case::cancelled(None, true)]
    fn leaf_actions_poison_all_contexts_after_error(
        #[case] bad_file: Option<Scalar>,
        #[case] cancelled: bool,
    ) {
        // GIVEN: two active leaf contexts and a stream with one valid batch, one failing batch,
        // and two follow-up batches for both leaves.
        let engine = SyncEngine::new();
        let a = "memory:///table/a.parquet";
        let b = "memory:///table/b.parquet";
        let error = match bad_file {
            Some(file) => Ok(leaf_file_batch(&engine, file)),
            None if cancelled => Err(KernelError::Cancelled),
            None => Err(KernelError::generic("read error")),
        };
        let transform = Arc::new(
            EntryTransform::try_new(&engine, &read_ctx(), ManifestKind::leaf(None)).unwrap(),
        );
        let contexts = [a, b].map(|file| {
            let context =
                LeafReadContext::new(&engine, &transform, file, &valid_parent(), Predicate::FALSE)
                    .unwrap();
            (file.to_string(), context)
        });
        let mut actions = LeafToAddActions {
            pending: HashMap::from(contexts),
            batches: Some(Box::new(
                vec![
                    Ok(leaf_file_batch(&engine, a.into())),
                    error,
                    Ok(leaf_file_batch(&engine, b.into())),
                    Ok(leaf_file_batch(&engine, a.into())),
                ]
                .into_iter(),
            )),
        };

        // WHEN: the first valid batch succeeds and the next batch triggers the error.
        assert!(actions.next().unwrap().is_ok());
        let first_error = actions.next().unwrap().err().unwrap();

        // THEN: the error poisons all contexts, later batches for both leaves fail, and the
        // iterator fuses at EOF.
        if cancelled {
            assert!(matches!(first_error, KernelError::Cancelled));
        }
        assert!(actions.pending.is_empty());
        assert!(actions.next().unwrap().is_err());
        assert!(actions.next().unwrap().is_err());
        assert!(actions.next().is_none());
        assert!(actions.next().is_none());
    }

    #[rstest]
    #[case::parent_missing_sequence_number(
        |leaf: &mut ContentTreeNodeEntry| leaf.tracking.sequence_number = None,
        vec![],
        "missing required tracking field 'sequence_number' (leaf manifest \
         'memory:///table/metadata/leaf.parquet')"
    )]
    #[case::data_manifest_in_leaf(
        |_: &mut ContentTreeNodeEntry| {},
        vec![data_manifest_entry("nested.parquet", 1, TrackingStatus::Added)],
        "AMT leaf manifest entry 'nested.parquet' has content type DataManifest"
    )]
    fn read_add_actions_from_amt_rejects_malformed_leaf(
        #[case] edit_parent: fn(&mut ContentTreeNodeEntry),
        #[case] leaf_entries: Vec<ContentTreeNodeEntry>,
        #[case] message: &str,
    ) {
        let engine = SyncEngine::in_memory();
        let mut leaf = write_leaf(&engine, "metadata/leaf.parquet", &leaf_entries, 5, 100);
        edit_parent(&mut leaf);
        let checkpoint = write_root(&engine, &[leaf]);
        assert_result_error_with_message(read_tree(&engine, &checkpoint), message);
    }

    #[rstest]
    #[case::pre_v4_leaf(
        |leaf: &mut ContentTreeNodeEntry| leaf.manifest_info.as_mut().unwrap().format_version = 0,
        "has manifest_info.format_version 0",
        "'memory:///table/metadata/leaf.parquet'"
    )]
    // Checked on the root entry, so the error names the stored location.
    #[case::column_files(
        |leaf: &mut ContentTreeNodeEntry| leaf.column_files = Some(vec![test_column_file()]),
        "has column_files set",
        "'metadata/leaf.parquet'"
    )]
    fn read_add_actions_from_amt_rejects_unreadable_leaf(
        #[case] edit_parent: fn(&mut ContentTreeNodeEntry),
        #[case] message: &str,
        #[case] location: &str,
    ) {
        let engine = SyncEngine::in_memory();
        let mut leaf = write_leaf(&engine, "metadata/leaf.parquet", &[], 5, 100);
        edit_parent(&mut leaf);
        let checkpoint = write_root(&engine, &[leaf]);
        let err = read_tree(&engine, &checkpoint).unwrap_err().to_string();
        assert!(err.contains(message), "{err}");
        assert!(err.contains(location), "{err}");
    }

    /// Sets `positions` as `leaf`'s manifest deletion vector.
    fn with_manifest_dv(mut leaf: ContentTreeNodeEntry, positions: &[u32]) -> ContentTreeNodeEntry {
        leaf.manifest_info.as_mut().unwrap().dv = Some(mumbling_bitmap(positions));
        leaf
    }

    #[rstest]
    fn read_add_actions_from_amt_skips_manifest_dv_positions_keeping_row_ids(
        #[values(ReadShape::AsIs, ReadShape::Split)] shape: ReadShape,
    ) {
        let engine = shaped_engine(shape);
        let with_dv = write_leaf(
            &engine,
            "metadata/with_dv.parquet",
            &[
                leaf_entry("a.parquet", 100, 10, None, None, None),
                leaf_entry("b.parquet", 200, 20, None, None, None),
                leaf_entry("c.parquet", 300, 30, None, None, None),
                leaf_entry("d.parquet", 400, 40, None, None, None),
            ],
            5,
            1000,
        );
        // Positions restart at 0 for every leaf, so this deletion vector removes `e.parquet`.
        let second_with_dv = write_leaf(
            &engine,
            "metadata/second_with_dv.parquet",
            &[
                leaf_entry("e.parquet", 500, 5, None, None, None),
                leaf_entry("f.parquet", 600, 6, None, None, None),
            ],
            6,
            9000,
        );
        let last = write_leaf(
            &engine,
            "metadata/last.parquet",
            &[leaf_entry("g.parquet", 700, 7, None, None, None)],
            7,
            20000,
        );
        // Each leaf has its own parent sequence number and manifest deletion vector, so a value
        // from one leaf reaching another changes the output.
        let checkpoint = write_root(
            &engine,
            &[
                with_manifest_dv(with_dv, &[1, 3]),
                // Positions 2 and 5 are past the leaf's 2 entries, so they remove nothing.
                with_manifest_dv(second_with_dv, &[0, 2, 5]),
                // Position 1 is past the last leaf's only entry.
                with_manifest_dv(last, &[1]),
            ],
        );

        let actual = read_tree(&engine, &checkpoint).unwrap();
        // The removed `b.parquet` still consumes its 20 row IDs, so `c.parquet` keeps the
        // `baseRowId` it had before the deletion vector was set.
        let expected = expected_adds(
            &engine,
            &[
                ("a.parquet", 100, 1000, 5),
                ("c.parquet", 300, 1030, 5),
                ("f.parquet", 600, 9005, 6),
                ("g.parquet", 700, 20000, 7),
            ],
        );
        assert_eq!(
            concat_batches(&expected.schema(), &actual).unwrap(),
            expected
        );
    }

    #[rstest]
    // The root's only entry references the leaf, so the root batch converts to no `Add`.
    #[case::root_of_only_leaf_refs(
        ReadShape::AsIs,
        None,
        &[("a.parquet", 100, 1000, 5), ("b.parquet", 200, 1010, 5)]
    )]
    // Each leaf entry is read as its own batch, and the manifest deletion vector removes one.
    #[case::leaf_batch_removed_by_manifest_dv(
        ReadShape::Split,
        Some(&[0][..]),
        &[("b.parquet", 200, 1010, 5)]
    )]
    fn read_add_actions_from_amt_yields_no_empty_batches(
        #[case] shape: ReadShape,
        #[case] manifest_dv: Option<&[u32]>,
        #[case] expected: &[(&str, i64, i64, i64)],
    ) {
        // GIVEN: a root whose only entry references a leaf of two entries, read per `shape`.
        let engine = shaped_engine(shape);
        let leaf = write_leaf(
            &engine,
            "metadata/leaf.parquet",
            &[
                leaf_entry("a.parquet", 100, 10, None, None, None),
                leaf_entry("b.parquet", 200, 20, None, None, None),
            ],
            5,
            1000,
        );
        let leaf_ref = match manifest_dv {
            Some(positions) => with_manifest_dv(leaf, positions),
            None => leaf,
        };
        let checkpoint = write_root(&engine, &[leaf_ref]);

        // WHEN: the content tree is read.
        let actual = read_tree(&engine, &checkpoint).unwrap();

        // THEN: the read returns one batch holding every expected `Add`, and no empty batch for
        // the input batches whose entries are all dropped.
        assert_eq!(actual, vec![expected_adds(&engine, expected)]);
    }

    #[rstest]
    #[case::unrepresentable_deletion_vector(|e: &mut ContentTreeNodeEntry| {
        e.deletion_vector = Some(DeletionVectorInfo {
            size_in_bytes: 7,
            ..test_dv_info()
        });
    })]
    // The strict casts of the `Add` deletion vector never see a removed entry.
    #[case::out_of_range_deletion_vector_offset(|e: &mut ContentTreeNodeEntry| {
        e.deletion_vector = Some(DeletionVectorInfo {
            offset: i64::from(i32::MAX) + 1,
            ..test_dv_info()
        });
    })]
    #[case::out_of_range_deletion_vector_size(|e: &mut ContentTreeNodeEntry| {
        e.deletion_vector = Some(DeletionVectorInfo {
            size_in_bytes: i64::from(i32::MAX) + 10,
            ..test_dv_info()
        });
    })]
    #[case::column_files(
        |e: &mut ContentTreeNodeEntry| e.column_files = Some(vec![test_column_file()])
    )]
    #[case::partition_spec(|e: &mut ContentTreeNodeEntry| e.spec_id = Some(3))]
    #[case::modified_snapshot_id(
        |e: &mut ContentTreeNodeEntry| e.tracking.modified_snapshot_id = Some(3)
    )]
    fn read_add_actions_from_amt_does_not_validate_manifest_dv_removed_entry(
        #[case] edit_removed: fn(&mut ContentTreeNodeEntry),
    ) {
        let engine = SyncEngine::in_memory();
        let mut removed = leaf_entry("removed.parquet", 1, 1, None, None, None);
        edit_removed(&mut removed);
        let kept = with_status(
            leaf_entry("kept.parquet", 1, 1, Some(1), Some(4), Some(500)),
            TrackingStatus::Existing,
        );
        let leaf = write_leaf(&engine, "metadata/leaf.parquet", &[removed, kept], 5, 100);
        let checkpoint = write_root(&engine, &[with_manifest_dv(leaf, &[0])]);

        let actual = read_tree(&engine, &checkpoint).unwrap();
        let expected = expected_adds(&engine, &[("kept.parquet", 1, 500, 4)]);
        assert_eq!(
            concat_batches(&expected.schema(), &actual).unwrap(),
            expected
        );
    }

    #[rstest]
    #[case::data_manifest(
        |e: &mut ContentTreeNodeEntry| e.content_type = DataContentType::DataManifest,
        "has content type DataManifest"
    )]
    #[case::existing_null_sequence_number(
        |e: &mut ContentTreeNodeEntry| e.tracking.status = TrackingStatus::Existing,
        "live non-Added leaf entry has a null 'sequence_number'"
    )]
    #[case::added_negative_record_count(
        |e: &mut ContentTreeNodeEntry| {
            e.tracking.first_row_id = None;
            e.record_count = -1;
        },
        "negative 'record_count'"
    )]
    fn read_add_actions_from_amt_rejects_malformed_manifest_dv_removed_entry(
        #[case] edit_removed: fn(&mut ContentTreeNodeEntry),
        #[case] message: &str,
    ) {
        let engine = SyncEngine::in_memory();
        let mut removed = leaf_entry("removed.parquet", 1, 1, Some(1), None, Some(1));
        edit_removed(&mut removed);
        let leaf = write_leaf(&engine, "metadata/leaf.parquet", &[removed], 5, 100);
        let checkpoint = write_root(&engine, &[with_manifest_dv(leaf, &[0])]);
        assert_result_error_with_message(read_tree(&engine, &checkpoint), message);
    }

    #[rstest]
    #[case::malformed(
        Bytes::from_static(b"dv"),
        "'memory:///table/metadata/leaf.parquet' has a malformed manifest_info.dv"
    )]
    fn read_add_actions_from_amt_rejects_invalid_manifest_dv(
        #[case] dv: Bytes,
        #[case] message: &str,
    ) {
        let engine = SyncEngine::in_memory();
        let mut leaf = write_leaf(&engine, "metadata/leaf.parquet", &[], 5, 100);
        leaf.manifest_info.as_mut().unwrap().dv = Some(dv);
        let checkpoint = write_root(&engine, &[leaf]);
        assert_result_error_with_message(read_tree(&engine, &checkpoint), message);
    }

    #[test]
    fn read_add_actions_from_amt_errors_on_every_batch_after_first_leaf_error() {
        let engine = shaped_engine(ReadShape::Split);
        let malformed = write_leaf(
            &engine,
            "metadata/malformed.parquet",
            &[data_manifest_entry(
                "nested.parquet",
                1,
                TrackingStatus::Added,
            )],
            5,
            100,
        );
        let valid = write_leaf(
            &engine,
            "metadata/valid.parquet",
            &[leaf_entry("a.parquet", 100, 10, None, None, None)],
            6,
            200,
        );
        let checkpoint = write_root(&engine, &[malformed, valid]);
        let results: Vec<_> = read_add_actions_from_amt(&engine, &checkpoint, &read_ctx(), None)
            .unwrap()
            .collect();
        let first_error = results.iter().position(KernelResult::is_err).unwrap();
        let after = &results[first_error + 1..];
        assert!(!after.is_empty());
        assert!(after.iter().all(KernelResult::is_err));
    }

    #[test]
    fn read_add_actions_from_amt_errors_on_missing_leaf() {
        let engine = SyncEngine::in_memory();
        let missing = data_manifest_entry("metadata/missing.parquet", 1, TrackingStatus::Added);
        let checkpoint = write_root(&engine, &[missing]);
        assert_result_error_with_message(
            read_tree(&engine, &checkpoint),
            "metadata/missing.parquet",
        );
    }

    #[test]
    fn read_add_actions_from_amt_rejects_duplicate_leaf() {
        let engine = SyncEngine::in_memory();
        let leaf = write_leaf(&engine, "metadata/leaf.parquet", &[], 5, 100);
        let checkpoint = write_root(&engine, &[leaf.clone(), leaf]);
        assert_result_error_with_message(
            read_tree(&engine, &checkpoint),
            "references leaf manifest 'memory:///table/metadata/leaf.parquet' more than once",
        );
    }

    #[rstest]
    fn leaf_actions_reject_duplicate_locations_including_skipped_leaves(
        #[values(false, true)] first_skipped: bool,
        #[values(false, true)] second_skipped: bool,
    ) {
        let engine = SyncEngine::in_memory();
        let leaf = write_leaf(&engine, "metadata/leaf.parquet", &[], 5, 100);
        let mut leaves = collect_entry_leaf_refs(&[&[leaf.clone(), leaf]]).unwrap();
        leaves[0].skipped = first_skipped;
        leaves[1].skipped = second_skipped;
        let result = LeafToAddActions::try_new(&engine, leaves, &read_ctx(), None);
        assert!(matches!(result, Err(KernelError::InvalidCheckpoint(_))));
    }

    /// Root and leaf entry locations are encoded into `add.path`; a deleted entry's location is
    /// neither encoded nor validated, since it does not become an `Add`.
    #[test]
    fn read_add_actions_from_amt_encodes_root_and_leaf_paths() {
        let engine = SyncEngine::in_memory();
        let leaf = write_leaf(
            &engine,
            "metadata/leaf.parquet",
            &[leaf_entry("c d.parquet", 100, 10, None, None, None)],
            5,
            100,
        );
        let deleted = with_status(
            added_data_entry("../gone x.parquet", 1, 1, 0, 0),
            TrackingStatus::Deleted,
        );
        let checkpoint = write_root(
            &engine,
            &[
                added_data_entry("a b.parquet", 100, 10, 0, 5),
                deleted,
                leaf,
            ],
        );

        let paths: Vec<_> = read_tree(&engine, &checkpoint)
            .unwrap()
            .iter()
            .flat_map(|batch| action_paths(batch, ADD_NAME))
            .collect();

        assert_eq!(paths, ["a%20b.parquet", "c%20d.parquet"]);
    }

    #[test]
    fn read_add_actions_from_amt_rejects_dot_segment_in_live_location() {
        let engine = SyncEngine::in_memory();
        let checkpoint = write_root(&engine, &[added_data_entry("../a.parquet", 1, 1, 0, 0)]);
        assert_result_error_with_message(
            read_tree(&engine, &checkpoint),
            "contains a '.' or '..' segment",
        );
    }

    #[test]
    fn read_add_actions_from_amt_stops_when_cancelled() {
        let engine = SyncEngine::in_memory();
        let leaf = write_leaf(
            &engine,
            "metadata/leaf.parquet",
            &[leaf_entry("b.parquet", 100, 10, None, None, None)],
            5,
            100,
        );
        let checkpoint = write_root(
            &engine,
            &[added_data_entry("a.parquet", 100, 10, 0, 5), leaf],
        );
        let read = |token: CancellationTokenRef| {
            read_add_actions_from_amt(&engine, &checkpoint, &read_ctx(), Some(&token))
        };

        let cancelled = Arc::new(TestCancellationToken::cancelled());
        assert!(matches!(
            read(cancelled),
            Err(Error::Kernel(KernelError::Cancelled))
        ));

        let token = Arc::new(TestCancellationToken::default());
        let mut batches = read(token.clone()).unwrap();
        token.cancel();
        // The root manifest is read eagerly, so only the leaf read is stopped.
        assert!(batches.next().unwrap().is_ok());
        assert!(matches!(batches.next(), Some(Err(KernelError::Cancelled))));
    }

    #[test]
    fn read_add_actions_from_amt_errors_on_missing_root() {
        let engine = SyncEngine::in_memory();
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, 1, 1).unwrap();
        assert_result_error_with_message(read_tree(&engine, &checkpoint), ROOT_PATH);
    }

    #[test]
    fn converts_added_data_entries_to_add_actions() {
        let engine = SyncEngine::new();
        let entries = [
            added_data_entry("a.parquet", 100, 10, 0, 5),
            added_data_entry("b.parquet", 200, 20, 10, 5),
        ];
        let out = convert_root_entries_to_add_actions(
            &engine,
            entry_batch(&engine, &entries).as_ref(),
            &read_ctx(),
        )
        .unwrap();

        let expected = expected_batch(
            &engine,
            &[
                expected_add_row("a.parquet", 100, 0, 5),
                expected_add_row("b.parquet", 200, 10, 5),
            ],
        );
        assert_eq!(
            out.try_into_record_batch().unwrap(),
            expected.try_into_record_batch().unwrap()
        );
    }

    #[test]
    fn root_entry_converter_is_reusable_across_batches() {
        let engine = SyncEngine::new();
        let converter = root_converter(&engine, &read_ctx());
        let mut deleted = added_data_entry("deleted.parquet", 1, 1, 0, 0);
        deleted.tracking.status = TrackingStatus::Deleted;
        let batches = [
            vec![added_data_entry("a.parquet", 100, 10, 0, 5)],
            vec![deleted, added_data_entry("b.parquet", 200, 20, 10, 6)],
        ];
        let expected = [
            expected_add_row("a.parquet", 100, 0, 5),
            expected_add_row("b.parquet", 200, 10, 6),
        ];

        for (entries, row) in batches.iter().zip(expected) {
            let adds = convert_with(&converter, entry_batch(&engine, entries).as_ref()).unwrap();
            assert_eq!(
                adds.try_into_record_batch().unwrap(),
                expected_batch(&engine, &[row])
                    .try_into_record_batch()
                    .unwrap()
            );
        }
    }

    #[test]
    fn output_schema_matches_log_add_schema() {
        let engine = SyncEngine::new();
        let entries = [added_data_entry("a.parquet", 1, 1, 0, 0)];
        let out = convert_root_entries_to_add_actions(
            &engine,
            entry_batch(&engine, &entries).as_ref(),
            &read_ctx(),
        )
        .unwrap()
        .try_into_record_batch()
        .unwrap();
        let schema = StructType::try_from_arrow(out.schema().as_ref()).unwrap();
        assert_eq!(&schema, LOG_ADD_SCHEMA.as_ref());
    }

    #[test]
    fn drops_tombstone_and_non_data_entries() {
        let engine = SyncEngine::new();
        let mut deleted = added_data_entry("deleted.parquet", 1, 1, 0, 0);
        deleted.tracking.status = TrackingStatus::Deleted;
        let mut manifest = added_data_entry("manifest.parquet", 1, 1, 0, 0);
        manifest.content_type = DataContentType::DataManifest;
        manifest.manifest_info = Some(ManifestInfo::default());
        let live = added_data_entry("live.parquet", 42, 7, 3, 9);

        let out = convert_root_entries_to_add_actions(
            &engine,
            entry_batch(&engine, &[deleted, manifest, live]).as_ref(),
            &read_ctx(),
        )
        .unwrap();
        let expected = expected_batch(&engine, &[expected_add_row("live.parquet", 42, 3, 9)]);
        assert_eq!(
            out.try_into_record_batch().unwrap(),
            expected.try_into_record_batch().unwrap()
        );
    }

    #[rstest]
    #[case(TrackingStatus::Existing, true)]
    #[case(TrackingStatus::Added, true)]
    #[case(TrackingStatus::Modified, true)]
    #[case(TrackingStatus::Deleted, false)]
    #[case(TrackingStatus::Replaced, false)]
    fn selects_only_live_data_entries(
        #[case] status: TrackingStatus,
        #[case] live: bool,
        #[values(DataContentType::Data, DataContentType::DataManifest)]
        content_type: DataContentType,
    ) {
        let mut entry = added_data_entry("f.parquet", 10, 5, 0, 1);
        entry.tracking.status = status;
        entry.content_type = content_type;
        if content_type == DataContentType::DataManifest {
            entry.manifest_info = Some(ManifestInfo::default());
        }
        let kept = live && content_type == DataContentType::Data;
        assert_eq!(add_count(&[entry]), usize::from(kept));
    }

    #[rstest]
    fn live_delete_manifest_entry_errors(
        #[values(
            TrackingStatus::Existing,
            TrackingStatus::Added,
            TrackingStatus::Modified
        )]
        status: TrackingStatus,
    ) {
        let mut entry = added_data_entry("deletes.parquet", 1, 1, 0, 0);
        entry.content_type = DataContentType::DeleteManifest;
        entry.tracking.status = status;
        assert_unsupported(
            convert(&[entry]),
            "live DeleteManifest entry 'deletes.parquet'",
        );
    }

    /// Asserts `result` is an `Unsupported` error whose message contains `message`.
    fn assert_unsupported(result: KernelResult<Box<dyn EngineData>>, message: &str) {
        let err = result.err().unwrap();
        assert!(
            matches!(&err, KernelError::Unsupported(m) if m.contains(message)),
            "{err}"
        );
    }

    /// A dropped entry is not validated: an unsupported file format, partition spec, deletion
    /// vector, or null tracking values on it must not fail the read.
    #[rstest]
    fn dropped_entry_with_unsupported_fields_is_not_rejected(
        #[values(
            DataContentType::Data,
            DataContentType::DataManifest,
            DataContentType::DeleteManifest
        )]
        content_type: DataContentType,
        #[values(TrackingStatus::Deleted, TrackingStatus::Replaced)] status: TrackingStatus,
    ) {
        let mut entry = added_data_entry("dropped.parquet", 1, 1, 0, 0);
        entry.content_type = content_type;
        entry.tracking.status = status;
        entry.spec_id = Some(7);
        entry.deletion_vector = Some(DeletionVectorInfo {
            location: "s3://bu#ck/dv.bin".to_string(),
            size_in_bytes: 7,
            ..test_dv_info()
        });
        entry.tracking.modified_snapshot_id = Some(1);
        entry.tracking.first_row_id = None;
        entry.tracking.sequence_number = None;
        entry.column_files = Some(vec![test_column_file()]);
        let entry = with_field(&entry.into(), &[FILE_FORMAT], Scalar::from("orc"));
        assert_eq!(convert_struct(entry).unwrap().len(), 0);
    }

    #[rstest]
    #[case::null_first_row_id(None, Some(1), FIRST_ROW_ID)]
    #[case::null_sequence(Some(0), None, SEQUENCE_NUMBER)]
    #[case::both_null(None, None, FIRST_ROW_ID)]
    fn live_root_entry_with_null_tracking_field_errors(
        #[case] first_row_id: Option<i64>,
        #[case] sequence_number: Option<i64>,
        #[case] field: &str,
        #[values(
            TrackingStatus::Existing,
            TrackingStatus::Added,
            TrackingStatus::Modified
        )]
        status: TrackingStatus,
    ) {
        let mut entry = added_data_entry("f.parquet", 10, 5, 0, 1);
        entry.tracking.status = status;
        entry.tracking.first_row_id = first_row_id;
        entry.tracking.sequence_number = sequence_number;
        assert_missing_data(
            convert(&[entry]),
            &format!(
                "AMT root manifest entry 'f.parquet' is missing required tracking field '{field}'"
            ),
        );
    }

    // A live root DataManifest's tracking is required when its leaf is read, not by the root
    // `Add` checks.
    #[rstest]
    fn live_root_data_manifest_with_null_tracking_is_not_an_add(
        #[values(
            TrackingStatus::Existing,
            TrackingStatus::Added,
            TrackingStatus::Modified
        )]
        status: TrackingStatus,
    ) {
        let mut entry = data_manifest_entry("leaf.parquet", 1, status);
        entry.tracking.first_row_id = None;
        entry.tracking.sequence_number = None;
        assert_eq!(add_count(&[entry]), 0);
    }

    /// Asserts `result` is a `MissingData` error whose message contains `message`.
    fn assert_missing_data(result: KernelResult<Box<dyn EngineData>>, message: &str) {
        let err = result.err().unwrap();
        assert!(
            matches!(&err, KernelError::MissingData(m) if m.contains(message)),
            "{err}"
        );
    }

    #[rstest]
    #[case::content_type(&[CONTENT_TYPE], "Invalid AMT content type value: 5")]
    #[case::tracking_status(&[TRACKING, TRACKING_STATUS], "Invalid AMT tracking status value: 5")]
    fn unknown_enum_value_errors(
        #[case] path: &[&str],
        #[case] message: &str,
        #[values(
            added_data_entry("f.parquet", 1, 1, 0, 0),
            data_manifest_entry("leaf.parquet", 1, TrackingStatus::Existing)
        )]
        entry: ContentTreeNodeEntry,
    ) {
        let entry: StructData = entry.into();
        let result = convert_struct(with_field(&entry, path, Scalar::Integer(5)));
        assert_result_error_with_message(result, message);
    }

    #[rstest]
    fn live_data_entry_accepts_supported_fields(
        #[values("parquet", "PARQUET")] file_format: &str,
        #[values(None, Some(0))] spec_id: Option<i32>,
        #[values(None, Some(vec![]))] column_files: Option<Vec<ColumnFile>>,
    ) {
        let mut entry = added_data_entry("f.parquet", 1, 1, 0, 0);
        entry.spec_id = spec_id;
        entry.column_files = column_files;
        let entry = with_field(&entry.into(), &[FILE_FORMAT], Scalar::from(file_format));
        assert_eq!(convert_struct(entry).unwrap().len(), 1);
    }

    #[rstest]
    #[case::orc_file_format("orc", Some(0), "has file format 'orc'")]
    #[case::non_zero_spec_id("parquet", Some(1), "has spec_id 1")]
    fn live_data_entry_with_unsupported_field_errors(
        #[case] file_format: &str,
        #[case] spec_id: Option<i32>,
        #[case] message: &str,
    ) {
        let mut entry = added_data_entry("f.parquet", 1, 1, 0, 0);
        entry.spec_id = spec_id;
        let entry = with_field(&entry.into(), &[FILE_FORMAT], Scalar::from(file_format));
        assert_unsupported(convert_struct(entry), message);
    }

    #[rstest]
    #[case::file_format(&[FILE_FORMAT], Scalar::from("orc"), "entry 'kept.parquet' has file format")]
    #[case::spec_id(&[PARTITION_SPEC_ID], Scalar::Integer(2), "entry 'kept.parquet' has spec_id 2")]
    fn selected_entry_error_names_kept_entry_after_dropped_one(
        #[case] path: &[&str],
        #[case] value: Scalar,
        #[case] message: &str,
    ) {
        let dropped = with_status(
            added_data_entry("dropped.parquet", 1, 1, 0, 0),
            TrackingStatus::Deleted,
        );
        let kept = added_data_entry("kept.parquet", 1, 1, 1, 0);
        let rows = [dropped, kept].map(|entry| with_field(&entry.into(), path, value.clone()));
        let engine = SyncEngine::new();
        let batch = struct_batch(&engine, &rows);
        let result = convert_root_entries_to_add_actions(&engine, batch.as_ref(), &read_ctx());
        assert_unsupported(result, message);
    }

    #[rstest]
    #[case::added_modified_snapshot_id(
        TrackingStatus::Added,
        false,
        false,
        true,
        "has non-null 'modified_snapshot_id'"
    )]
    #[case::modified_column_files(
        TrackingStatus::Modified,
        false,
        true,
        true,
        "has non-empty 'column_files'"
    )]
    #[case::modified_dv_and_column_files(
        TrackingStatus::Modified,
        true,
        true,
        true,
        "has non-empty 'column_files'"
    )]
    fn live_entry_with_modification_errors(
        #[case] status: TrackingStatus,
        #[case] set_deletion_vector: bool,
        #[case] set_column_files: bool,
        #[case] set_modified_snapshot_id: bool,
        #[case] message: &str,
    ) {
        let mut entry = added_data_entry("f.parquet", 10, 5, 0, 1);
        entry.tracking.status = status;
        if set_deletion_vector {
            entry.deletion_vector = Some(test_dv_info());
        }
        if set_column_files {
            entry.column_files = Some(vec![test_column_file()]);
        }
        if set_modified_snapshot_id {
            entry.tracking.modified_snapshot_id = Some(1);
        }
        assert_unsupported(convert(&[entry]), message);
    }

    // The conversion's error cases are covered in `dv_conversion`; this checks each kind of check
    // runs on the read path.
    #[rstest]
    #[case::condition(
        DeletionVectorInfo { size_in_bytes: 7, ..test_dv_info() },
        "not a valid Iceberg blob size"
    )]
    #[case::absolute_location(
        DeletionVectorInfo { location: "s3://bu#ck/dv.bin".to_string(), ..test_dv_info() },
        "characters a URI does not allow"
    )]
    fn live_entry_with_unrepresentable_deletion_vector_errors(
        #[case] dv: DeletionVectorInfo,
        #[case] message: &str,
    ) {
        let mut entry = added_data_entry("f.parquet", 10, 5, 0, 1);
        entry.deletion_vector = Some(dv);
        let err = convert(&[entry]).err().unwrap();
        assert!(
            matches!(&err, KernelError::DeletionVector(m) if m.contains(message)),
            "{err}"
        );
    }

    #[rstest]
    #[case::kept(
        TrackingStatus::Added,
        Some(
            "deletion vector offset and size must fit in an i32): Invalid expression evaluation: \
             Strict cast of Int64 to integer failed: Cast error: Can't cast value 2147483648"
        )
    )]
    #[case::dropped(TrackingStatus::Deleted, None)]
    fn out_of_range_deletion_vector_errors_only_for_kept_entries(
        #[case] status: TrackingStatus,
        #[case] expected_error: Option<&str>,
    ) {
        // GIVEN: an entry whose deletion vector offset does not fit in an i32, and a live entry.
        let mut entry = added_data_entry("data.parquet", 10, 5, 0, 1);
        entry.tracking.status = status;
        entry.deletion_vector = Some(DeletionVectorInfo {
            offset: i64::from(i32::MAX) + 1,
            ..test_dv_info()
        });
        let live = added_data_entry("live.parquet", 10, 5, 5, 1);
        // WHEN: the entries are converted to Add actions.
        let result = convert(&[entry, live]);
        // THEN: a kept entry fails the strict cast, and a dropped entry is never cast, so only the
        // live entry becomes an Add.
        match expected_error {
            Some(message) => assert_result_error_with_message(result, message),
            None => assert_eq!(result.unwrap().len(), 1),
        }
    }

    #[test]
    fn empty_input_yields_empty_batch() {
        let engine = SyncEngine::new();
        let out = convert_root_entries_to_add_actions(
            &engine,
            entry_batch(&engine, &[]).as_ref(),
            &read_ctx(),
        )
        .unwrap();
        assert_eq!(out.len(), 0);
    }

    // === Leaf read path ===

    /// A leaf `Data`/`Added` entry; `sequence_number` sets both sequence fields.
    fn leaf_entry(
        path: &str,
        size: i64,
        num_records: i64,
        snapshot_id: Option<i64>,
        sequence_number: Option<i64>,
        first_row_id: Option<i64>,
    ) -> ContentTreeNodeEntry {
        let mut entry = added_data_entry(path, size, num_records, 0, 0);
        entry.tracking.snapshot_id = snapshot_id;
        entry.tracking.sequence_number = sequence_number;
        entry.tracking.file_sequence_number = sequence_number;
        entry.tracking.first_row_id = first_row_id;
        entry
    }

    /// Returns `entry` with its tracking status set to `status`.
    fn with_status(
        mut entry: ContentTreeNodeEntry,
        status: TrackingStatus,
    ) -> ContentTreeNodeEntry {
        entry.tracking.status = status;
        entry
    }

    /// Tracking info for a root `DataManifest` entry referencing a leaf.
    fn parent_tracking(
        snapshot_id: Option<i64>,
        sequence_number: Option<i64>,
        file_sequence_number: Option<i64>,
        first_row_id: Option<i64>,
    ) -> TrackingInfo {
        TrackingInfo {
            status: TrackingStatus::Added,
            snapshot_id,
            modified_snapshot_id: None,
            sequence_number,
            file_sequence_number,
            first_row_id,
            deleted_positions: None,
            replaced_positions: None,
        }
    }

    /// A fully-populated parent (snapshot 7, sequence 5, `first_row_id` 100) for the common case.
    fn valid_parent() -> TrackingInfo {
        parent_tracking(Some(7), Some(5), Some(5), Some(100))
    }

    #[test]
    fn leaf_inherits_sequence_and_assigns_first_row_id() {
        let engine = SyncEngine::new();
        let entries = [
            leaf_entry("a.parquet", 100, 10, None, None, None),
            leaf_entry("b.parquet", 200, 20, None, None, None),
        ];
        let mut ctx = leaf_ctx(&engine, Predicate::FALSE);
        let out = ctx
            .convert_leaf_entries_to_add_actions(leaf_batch(&engine, &entries, 0).as_ref())
            .unwrap();
        // baseRowId is prefix-summed from the parent's 100 by record_count; defaultRowCommitVersion
        // inherits the parent's sequence number 5.
        let expected = expected_batch(
            &engine,
            &[
                expected_add_row("a.parquet", 100, 100, 5),
                expected_add_row("b.parquet", 200, 110, 5),
            ],
        );
        assert_eq!(
            out.try_into_record_batch().unwrap(),
            expected.try_into_record_batch().unwrap()
        );
    }

    #[test]
    fn leaf_preserves_its_own_non_null_inherited_fields() {
        let engine = SyncEngine::new();
        // The entry carries its own sequence 99 and first_row_id 500, which win over the parent's.
        let entries = [leaf_entry(
            "a.parquet",
            100,
            10,
            Some(3),
            Some(99),
            Some(500),
        )];
        let mut ctx = leaf_ctx(&engine, Predicate::FALSE);
        let out = ctx
            .convert_leaf_entries_to_add_actions(leaf_batch(&engine, &entries, 0).as_ref())
            .unwrap();
        let expected = expected_batch(&engine, &[expected_add_row("a.parquet", 100, 500, 99)]);
        assert_eq!(
            out.try_into_record_batch().unwrap(),
            expected.try_into_record_batch().unwrap()
        );
    }

    /// `preceding` entries need no `first_row_id` assignment, so the trailing `Added` null-id entry
    /// is still assigned the parent's seed 100. `expected_preceding` lists the surviving
    /// `(path, baseRowId, defaultRowCommitVersion)` of `preceding`.
    #[rstest]
    #[case::added_own_id(
        vec![leaf_entry("p.parquet", 1, 7, None, None, Some(500))],
        vec![("p.parquet", 500, 5)]
    )]
    #[case::existing_own_ids(
        vec![with_status(leaf_entry("p.parquet", 1, 7, Some(3), Some(9), Some(500)), TrackingStatus::Existing)],
        vec![("p.parquet", 500, 9)]
    )]
    #[case::modified_own_ids(
        vec![with_status(leaf_entry("p.parquet", 1, 7, Some(3), Some(9), Some(500)), TrackingStatus::Modified)],
        vec![("p.parquet", 500, 9)]
    )]
    #[case::deleted_own_id(
        vec![with_status(leaf_entry("p.parquet", 1, 7, None, None, Some(999)), TrackingStatus::Deleted)],
        vec![]
    )]
    #[case::deleted_null_id(
        vec![with_status(leaf_entry("p.parquet", 1, 7, None, None, None), TrackingStatus::Deleted)],
        vec![]
    )]
    #[case::replaced_null_id(
        vec![with_status(leaf_entry("p.parquet", 1, 7, None, None, None), TrackingStatus::Replaced)],
        vec![]
    )]
    #[case::mixed_order(
        vec![
            with_status(leaf_entry("e.parquet", 1, 7, Some(3), Some(9), Some(500)), TrackingStatus::Existing),
            with_status(leaf_entry("d.parquet", 1, 7, None, None, None), TrackingStatus::Deleted),
        ],
        vec![("e.parquet", 500, 9)]
    )]
    fn leaf_entry_not_needing_assignment_does_not_advance_next_row_id(
        #[case] preceding: Vec<ContentTreeNodeEntry>,
        #[case] expected_preceding: Vec<(&str, i64, i64)>,
    ) {
        let engine = SyncEngine::new();
        let mut entries = preceding;
        entries.push(leaf_entry("a.parquet", 1, 10, None, None, None));
        let mut ctx = leaf_ctx(&engine, Predicate::FALSE);
        let out = ctx
            .convert_leaf_entries_to_add_actions(leaf_batch(&engine, &entries, 0).as_ref())
            .unwrap();
        let expected_rows: Vec<_> = expected_preceding
            .into_iter()
            .chain([("a.parquet", 100, 5)])
            .map(|(path, base_row_id, version)| expected_add_row(path, 1, base_row_id, version))
            .collect();
        let expected = expected_batch(&engine, &expected_rows);
        assert_eq!(
            out.try_into_record_batch().unwrap(),
            expected.try_into_record_batch().unwrap()
        );
    }

    #[test]
    fn first_row_id_assignment_continues_across_batches() {
        let engine = SyncEngine::new();
        let mut ctx = leaf_ctx(&engine, Predicate::FALSE);

        let batch1 = [
            leaf_entry("a.parquet", 1, 10, None, None, None),
            leaf_entry("b.parquet", 1, 20, None, None, None),
        ];
        let out1 = ctx
            .convert_leaf_entries_to_add_actions(leaf_batch(&engine, &batch1, 0).as_ref())
            .unwrap();
        let expected1 = expected_batch(
            &engine,
            &[
                expected_add_row("a.parquet", 1, 100, 5),
                expected_add_row("b.parquet", 1, 110, 5),
            ],
        );
        assert_eq!(
            out1.try_into_record_batch().unwrap(),
            expected1.try_into_record_batch().unwrap()
        );

        // Assignment continues from the previous batch: 100 + 10 + 20 = 130.
        let batch2 = [leaf_entry("c.parquet", 1, 5, None, None, None)];
        let out2 = ctx
            .convert_leaf_entries_to_add_actions(leaf_batch(&engine, &batch2, 2).as_ref())
            .unwrap();
        let expected2 = expected_batch(&engine, &[expected_add_row("c.parquet", 1, 130, 5)]);
        assert_eq!(
            out2.try_into_record_batch().unwrap(),
            expected2.try_into_record_batch().unwrap()
        );
    }

    #[test]
    fn manifest_dv_removes_entries_by_row_index_across_batches() {
        let engine = SyncEngine::new();
        let removed = manifest_dv_removed(mumbling_bitmap(&[1, 3])).unwrap();
        let mut ctx = leaf_ctx(&engine, removed);
        let mut next_row_index = 0;
        let mut convert = |entries: &[ContentTreeNodeEntry]| {
            let batch = leaf_batch(&engine, entries, next_row_index);
            next_row_index += entries.len() as i64;
            ctx.convert_leaf_entries_to_add_actions(batch.as_ref())
                .map(|out| out.try_into_record_batch().unwrap())
        };
        let expected = |rows: &[(&str, i64)]| {
            let rows: Vec<_> = rows
                .iter()
                .map(|&(path, base_row_id)| expected_add_row(path, 1, base_row_id, 5))
                .collect();
            expected_batch(&engine, &rows)
                .try_into_record_batch()
                .unwrap()
        };

        // Positions 0..=2: `b.parquet` (position 1) is removed but still consumes its row IDs.
        let out = convert(&[
            leaf_entry("a.parquet", 1, 10, None, None, None),
            leaf_entry("b.parquet", 1, 20, None, None, None),
            leaf_entry("c.parquet", 1, 30, None, None, None),
        ])
        .unwrap();
        assert_eq!(out, expected(&[("a.parquet", 100), ("c.parquet", 130)]));

        // Positions 3..=4: `d.parquet` (position 3) is removed.
        let out = convert(&[
            leaf_entry("d.parquet", 1, 40, None, None, None),
            leaf_entry("e.parquet", 1, 50, None, None, None),
        ])
        .unwrap();
        assert_eq!(out, expected(&[("e.parquet", 200)]));
    }

    #[rstest]
    fn leaf_live_non_added_entry_with_null_sequence_number_errors(
        #[values(TrackingStatus::Existing, TrackingStatus::Modified)] status: TrackingStatus,
    ) {
        // Only Added entries inherit `sequence_number`, so a live non-Added entry without one is
        // rejected.
        let engine = SyncEngine::new();
        let entry = with_status(
            leaf_entry("e.parquet", 1, 7, Some(3), None, Some(500)),
            status,
        );
        let mut ctx = leaf_ctx(&engine, Predicate::FALSE);
        let result =
            ctx.convert_leaf_entries_to_add_actions(leaf_batch(&engine, &[entry], 0).as_ref());
        assert_result_error_with_message(result, SEQUENCE_NUMBER);
    }

    #[rstest]
    #[case::negative(-1, "negative")]
    #[case::overflow(i64::MAX, "overflow")]
    fn leaf_null_first_row_id_entry_bad_record_count_errors_only_when_live(
        #[case] record_count: i64,
        #[case] expected_message: &str,
        #[values(
            TrackingStatus::Added,
            TrackingStatus::Existing,
            TrackingStatus::Modified,
            TrackingStatus::Deleted,
            TrackingStatus::Replaced
        )]
        status: TrackingStatus,
        #[values(false, true)] removed: bool,
    ) {
        // A live entry with a null first_row_id is assigned row IDs even when the manifest
        // deletion vector removes it, so it rejects a negative record_count and a row-ID overflow
        // (seed 100 + i64::MAX). A non-live entry is not assigned any, so its record_count is not
        // used.
        let engine = SyncEngine::new();
        let entry = with_status(
            leaf_entry("a.parquet", 1, record_count, Some(3), Some(9), None),
            status,
        );
        let dv_removed = if removed {
            manifest_dv_removed(mumbling_bitmap(&[0])).unwrap()
        } else {
            Predicate::FALSE
        };
        let mut ctx = leaf_ctx(&engine, dv_removed);
        let result =
            ctx.convert_leaf_entries_to_add_actions(leaf_batch(&engine, &[entry], 0).as_ref());
        if status.is_live() {
            assert_result_error_with_message(result, expected_message);
        } else {
            assert_eq!(result.unwrap().len(), 0);
        }
    }

    /// `p.parquet` takes the parent's seed 100, so `a.parquet` starts after its 7 rows. A
    /// `p.parquet` the manifest deletion vector removes still consumes its row IDs but is not an
    /// `Add`.
    #[rstest]
    fn leaf_live_entry_with_null_first_row_id_is_assigned_and_advances_next_row_id(
        #[values(
            TrackingStatus::Added,
            TrackingStatus::Existing,
            TrackingStatus::Modified
        )]
        status: TrackingStatus,
        #[values(false, true)] removed: bool,
    ) {
        let engine = SyncEngine::new();
        let entries = [
            with_status(
                leaf_entry("p.parquet", 1, 7, Some(3), Some(9), None),
                status,
            ),
            leaf_entry("a.parquet", 1, 10, None, None, None),
        ];
        let dv_removed = if removed {
            manifest_dv_removed(mumbling_bitmap(&[0])).unwrap()
        } else {
            Predicate::FALSE
        };
        let mut ctx = leaf_ctx(&engine, dv_removed);
        let out = ctx
            .convert_leaf_entries_to_add_actions(leaf_batch(&engine, &entries, 0).as_ref())
            .unwrap();
        let preceding = (!removed).then_some(("p.parquet", 100, 9));
        let expected_rows: Vec<_> = preceding
            .into_iter()
            .chain([("a.parquet", 107, 5)])
            .map(|(path, base_row_id, version)| expected_add_row(path, 1, base_row_id, version))
            .collect();
        let expected = expected_batch(&engine, &expected_rows);
        assert_eq!(
            out.try_into_record_batch().unwrap(),
            expected.try_into_record_batch().unwrap()
        );
    }

    #[rstest]
    #[case::sequence(Some(7), None, Some(5), Some(100), SEQUENCE_NUMBER)]
    #[case::first_row_id(Some(7), Some(5), Some(5), None, FIRST_ROW_ID)]
    fn leaf_read_context_rejects_null_parent_field(
        #[case] snapshot_id: Option<i64>,
        #[case] sequence_number: Option<i64>,
        #[case] file_sequence_number: Option<i64>,
        #[case] first_row_id: Option<i64>,
        #[case] expected_field: &str,
    ) {
        let engine = SyncEngine::new();
        let parent = parent_tracking(
            snapshot_id,
            sequence_number,
            file_sequence_number,
            first_row_id,
        );
        let result = try_leaf_ctx(&engine, &parent, Predicate::FALSE);
        assert_result_error_with_message(result, expected_field);
    }

    #[rstest]
    #[case::data_manifest(
        &[CONTENT_TYPE],
        DataContentType::DataManifest.into(),
        "has content type DataManifest"
    )]
    #[case::delete_manifest(
        &[CONTENT_TYPE],
        DataContentType::DeleteManifest.into(),
        "has content type DeleteManifest"
    )]
    #[case::unknown_content_type(
        &[CONTENT_TYPE],
        Scalar::Integer(9),
        "Invalid AMT content type value: 9"
    )]
    #[case::unknown_status(
        &[TRACKING, TRACKING_STATUS],
        Scalar::Integer(9),
        "Invalid AMT tracking status value: 9"
    )]
    fn leaf_entry_with_bad_enum_value_errors(
        #[case] path: &[&str],
        #[case] value: Scalar,
        #[case] message: &str,
        #[values(
            TrackingStatus::Added,
            TrackingStatus::Existing,
            TrackingStatus::Deleted
        )]
        status: TrackingStatus,
        #[values(Predicate::FALSE, manifest_dv_removed(mumbling_bitmap(&[0])).unwrap())]
        removed: Predicate,
    ) {
        let engine = SyncEngine::new();
        let entry = with_status(
            leaf_entry("f.parquet", 10, 5, None, Some(1), Some(1)),
            status,
        );
        let entry = with_field(&entry.into(), path, value);
        let batch = with_row_indexes(struct_batch(&engine, &[entry]), [Scalar::Long(0)]);
        let mut ctx = leaf_ctx(&engine, removed);
        let err = ctx
            .convert_leaf_entries_to_add_actions(batch.as_ref())
            .err()
            .unwrap();
        assert!(
            matches!(&err, KernelError::Generic(m) if m.contains(message)),
            "{err}"
        );
    }

    #[rstest]
    #[case::empty(vec![], None)]
    #[case::rejected(vec![leaf_entry_with_column_files()], Some("has non-empty 'column_files'"))]
    fn leaf_batch_without_adds_preserves_next_row_id(
        #[case] entries: Vec<ContentTreeNodeEntry>,
        #[case] error: Option<&str>,
    ) {
        let engine = SyncEngine::new();
        let mut ctx = leaf_ctx(&engine, Predicate::FALSE);
        let result =
            ctx.convert_leaf_entries_to_add_actions(leaf_batch(&engine, &entries, 0).as_ref());
        match error {
            Some(message) => assert_result_error_with_message(result, message),
            None => assert_eq!(result.unwrap().len(), 0),
        }

        // The first batch consumed no row IDs, so the next entry starts at row ID 100.
        let out = ctx
            .convert_leaf_entries_to_add_actions(
                leaf_batch(
                    &engine,
                    &[leaf_entry("a.parquet", 1, 10, None, None, None)],
                    0,
                )
                .as_ref(),
            )
            .unwrap();
        let expected = expected_batch(&engine, &[expected_add_row("a.parquet", 1, 100, 5)]);
        assert_eq!(
            out.try_into_record_batch().unwrap(),
            expected.try_into_record_batch().unwrap()
        );
    }

    // === Leaf skipping ===

    /// Requests `schema`, skipping leaves by `predicate` over the physical column `stats_column`.
    fn skipping_request<'a>(
        schema: &'a StructType,
        predicate: Pred,
        stats_column: &str,
    ) -> AmtStatsRequest<'a> {
        let stats_columns = HashSet::from([ColumnName::new([stats_column])]);
        AmtStatsRequest::new(schema, Some(Arc::new(predicate)), &stats_columns)
    }

    /// The scan's physical Delta stats schema over the single column `column` of type `data_type`.
    fn delta_stats_schema(column: &str, data_type: DataType) -> StructType {
        let columns = |data_type: DataType| {
            StructType::new_unchecked([StructField::nullable(column, data_type)])
        };
        StructType::new_unchecked([
            StructField::nullable(NUM_RECORDS, DataType::LONG),
            StructField::nullable(NULL_COUNT, columns(DataType::LONG)),
            StructField::nullable(MIN_VALUES, columns(data_type.clone())),
            StructField::nullable(MAX_VALUES, columns(data_type)),
            StructField::nullable(TIGHT_BOUNDS, DataType::BOOLEAN),
        ])
    }

    /// The `content_stats` of a table's only column.
    struct ColumnStats {
        lower_bound: Scalar,
        upper_bound: Scalar,
        value_count: i64,
        null_value_count: i64,
        /// Read only for a floating-point column; `None` stands for an unknown count.
        nan_value_count: Option<i64>,
    }

    /// LONG stats over `[1, 9]` across 10 values, none null.
    const LONG_STATS: ColumnStats = ColumnStats {
        lower_bound: Scalar::Long(1),
        upper_bound: Scalar::Long(9),
        value_count: 10,
        null_value_count: 0,
        nan_value_count: None,
    };

    /// DOUBLE stats over `[1.0, 9.5]` across 10 values, none null or NaN.
    const DOUBLE_STATS: ColumnStats = ColumnStats {
        lower_bound: Scalar::Double(1.0),
        upper_bound: Scalar::Double(9.5),
        value_count: 10,
        null_value_count: 0,
        nan_value_count: Some(0),
    };

    /// A `content_stats` value of type `content_stats` whose single leaf holds `stats`, or a null
    /// value when `stats` is `None`.
    fn leaf_stats(content_stats: &StructType, stats: Option<&ColumnStats>) -> Scalar {
        let Some(stats) = stats else {
            return Scalar::Null(content_stats.clone().into());
        };
        let leaf_field = content_stats.fields().next().unwrap();
        let DataType::Struct(leaf) = leaf_field.data_type() else {
            panic!("leaf stats must be a struct");
        };
        let values = leaf.fields().map(|field| match field.name().as_str() {
            LOWER_BOUND => stats.lower_bound.clone(),
            UPPER_BOUND => stats.upper_bound.clone(),
            VALUE_COUNT => Scalar::Long(stats.value_count),
            NULL_VALUE_COUNT => Scalar::Long(stats.null_value_count),
            NAN_VALUE_COUNT => stats
                .nan_value_count
                .map_or(Scalar::Null(DataType::LONG), Scalar::Long),
            other => panic!("unexpected leaf stat '{other}'"),
        });
        let leaf =
            StructData::try_new(schema_ref! { ..(leaf.fields()) }, values.collect()).unwrap();
        let schema = schema_ref! { (leaf_field.clone()) };
        Scalar::Struct(StructData::try_new(schema, vec![Scalar::Struct(leaf)]).unwrap())
    }

    /// The only column of the table whose leaves [`filter_leaf`] filters.
    const TABLE_COLUMN: &str = "c";

    /// Whether the leaf filter reads or skips a leaf.
    #[derive(Debug, PartialEq)]
    enum LeafReadState {
        Read,
        Skipped,
    }

    /// Whether the leaf filter for `predicate` reads or skips the leaf of a root `DataManifest`
    /// entry referencing 3 leaf entries, with as many rows as its stats' `value_count`, whose
    /// stats for [`TABLE_COLUMN`] (of type `data_type`) are `stats`. `None` stands for an entry
    /// without stats.
    fn filter_leaf(
        data_type: DataType,
        stats: Option<ColumnStats>,
        predicate: Pred,
    ) -> LeafReadState {
        let engine = SyncEngine::new();
        let table =
            StructType::new_unchecked([field_with_id(TABLE_COLUMN, data_type.clone(), true, 1)]);
        let schema = delta_stats_schema(TABLE_COLUMN, data_type);
        let request = skipping_request(&schema, predicate, TABLE_COLUMN);
        let stats_read = StatsRead::from_physical_schema(&table, &request).unwrap();
        let content_stats = stats_read.content_stats.clone().unwrap();
        let mut entry = data_manifest_entry("leaf.parquet", 1, TrackingStatus::Added);
        entry.record_count = 3;
        if let Some(stats) = &stats {
            entry.manifest_info.as_mut().unwrap().added_rows_count = stats.value_count;
        }
        let batch = entry_batch_with_stats(
            &engine,
            &[entry],
            &content_stats,
            vec![leaf_stats(&content_stats, stats.as_ref())],
        );
        let root_schema = ManifestKind::root(Some(content_stats)).read_schema;
        let filter = stats_read.leaf_filter(&engine, root_schema).unwrap();
        let keep = filter.apply(batch.as_ref()).unwrap();
        match keep.as_slice() {
            [true] => LeafReadState::Read,
            [false] => LeafReadState::Skipped,
            keep => panic!("expected one row, got {keep:?}"),
        }
    }

    /// Microseconds of `4.000500s`: a timestamp a millisecond-truncated max stat would record as
    /// `4.000s`.
    const TS_MAX: i64 = 4_000_500;

    /// The root `DataManifest` entry's `content_stats` aggregate every row of its leaf, so a leaf
    /// is read only when they cannot rule out the predicate. The stats are converted to Delta
    /// stats and evaluated with Delta's data skipping rules, so the conversion's losses show up
    /// here: a max is treated as possibly truncated to milliseconds, and comparisons against a
    /// signed zero are decided in total order, as for Delta file stats.
    #[rstest]
    #[case::gt_above_max(
        DataType::LONG,
        Some(LONG_STATS),
        Pred::gt(col!(TABLE_COLUMN), lit(100i64)),
        LeafReadState::Skipped
    )]
    #[case::lt_above_min(
        DataType::LONG,
        Some(LONG_STATS),
        Pred::lt(col!(TABLE_COLUMN), lit(5i64)),
        LeafReadState::Read
    )]
    #[case::eq_outside_bounds(
        DataType::LONG,
        Some(LONG_STATS),
        Pred::eq(col!(TABLE_COLUMN), lit(10i64)),
        LeafReadState::Skipped
    )]
    #[case::eq_inside_bounds(
        DataType::LONG,
        Some(LONG_STATS),
        Pred::eq(col!(TABLE_COLUMN), lit(5i64)),
        LeafReadState::Read
    )]
    #[case::not_gt_below_min(
        DataType::LONG,
        Some(LONG_STATS),
        Pred::not(Pred::gt(col!(TABLE_COLUMN), lit(0i64))),
        LeafReadState::Skipped
    )]
    #[case::and_one_arm_rules_out(
        DataType::LONG,
        Some(LONG_STATS),
        Pred::and(Pred::gt(col!(TABLE_COLUMN), lit(0i64)), Pred::gt(col!(TABLE_COLUMN), lit(100i64))),
        LeafReadState::Skipped
    )]
    #[case::or_one_arm_matches(
        DataType::LONG,
        Some(LONG_STATS),
        Pred::or(Pred::lt(col!(TABLE_COLUMN), lit(0i64)), Pred::lt(col!(TABLE_COLUMN), lit(5i64))),
        LeafReadState::Read
    )]
    #[case::no_stats(DataType::LONG, None, Pred::gt(col!(TABLE_COLUMN), lit(100i64)), LeafReadState::Read)]
    #[case::unreferenced_column(
        DataType::LONG,
        Some(LONG_STATS),
        Pred::gt(col!("other"), lit(100i64)),
        LeafReadState::Read
    )]
    #[case::is_null_without_nulls(
        DataType::LONG,
        Some(LONG_STATS),
        Pred::is_null(col!(TABLE_COLUMN)),
        LeafReadState::Skipped
    )]
    #[case::is_null_with_nulls(
        DataType::LONG,
        Some(ColumnStats {
            null_value_count: 4,
            ..LONG_STATS
        }),
        Pred::is_null(col!(TABLE_COLUMN)),
        LeafReadState::Read
    )]
    #[case::is_not_null_all_null(
        DataType::LONG,
        Some(ColumnStats {
            lower_bound: Scalar::Null(DataType::LONG),
            upper_bound: Scalar::Null(DataType::LONG),
            null_value_count: 10,
            ..LONG_STATS
        }),
        Pred::is_not_null(col!(TABLE_COLUMN)),
        LeafReadState::Skipped
    )]
    #[case::is_not_null_null_count_equals_entry_count(
        DataType::LONG,
        Some(ColumnStats {
            value_count: 1000,
            null_value_count: 3,
            ..LONG_STATS
        }),
        Pred::is_not_null(col!(TABLE_COLUMN)),
        LeafReadState::Read
    )]
    #[case::string_above_max(
        DataType::STRING,
        Some(ColumnStats {
            lower_bound: "apple".into(),
            upper_bound: "banana".into(),
            ..LONG_STATS
        }),
        Pred::eq(col!(TABLE_COLUMN), lit("cherry")),
        LeafReadState::Skipped
    )]
    #[case::double_without_nan(
        DataType::DOUBLE,
        Some(DOUBLE_STATS),
        Pred::gt(col!(TABLE_COLUMN), lit(10.0f64)),
        LeafReadState::Skipped
    )]
    #[case::double_with_nan(
        DataType::DOUBLE,
        Some(ColumnStats {
            nan_value_count: Some(2),
            ..DOUBLE_STATS
        }),
        Pred::gt(col!(TABLE_COLUMN), lit(10.0f64)),
        LeafReadState::Read
    )]
    #[case::double_unknown_nan_count(
        DataType::DOUBLE,
        Some(ColumnStats {
            nan_value_count: None,
            ..DOUBLE_STATS
        }),
        Pred::gt(col!(TABLE_COLUMN), lit(10.0f64)),
        LeafReadState::Read
    )]
    #[case::double_below_min_with_nan(
        DataType::DOUBLE,
        Some(ColumnStats {
            nan_value_count: Some(2),
            ..DOUBLE_STATS
        }),
        Pred::lt(col!(TABLE_COLUMN), lit(0.5f64)),
        LeafReadState::Read
    )]
    #[case::double_below_min_without_nan(
        DataType::DOUBLE,
        Some(DOUBLE_STATS),
        Pred::lt(col!(TABLE_COLUMN), lit(0.5f64)),
        LeafReadState::Skipped
    )]
    #[case::double_negative_zero_against_positive_zero(
        DataType::DOUBLE,
        Some(ColumnStats {
            lower_bound: Scalar::Double(-0.0),
            upper_bound: Scalar::Double(-0.0),
            ..DOUBLE_STATS
        }),
        Pred::ge(col!(TABLE_COLUMN), lit(0.0f64)),
        LeafReadState::Skipped
    )]
    #[case::timestamp_above_max_by_more_than_a_millisecond(
        DataType::TIMESTAMP,
        Some(ColumnStats {
            lower_bound: Scalar::Timestamp(0),
            upper_bound: Scalar::Timestamp(TS_MAX),
            ..LONG_STATS
        }),
        Pred::gt(col!(TABLE_COLUMN), Scalar::Timestamp(TS_MAX + 1_000)),
        LeafReadState::Skipped
    )]
    #[case::timestamp_above_max_by_less_than_a_millisecond(
        DataType::TIMESTAMP,
        Some(ColumnStats {
            lower_bound: Scalar::Timestamp(0),
            upper_bound: Scalar::Timestamp(TS_MAX),
            ..LONG_STATS
        }),
        Pred::gt(col!(TABLE_COLUMN), Scalar::Timestamp(TS_MAX + 100)),
        LeafReadState::Read
    )]
    fn leaf_filter_reads_only_leaves_the_stats_cannot_rule_out(
        #[case] data_type: DataType,
        #[case] stats: Option<ColumnStats>,
        #[case] predicate: Pred,
        #[case] expected: LeafReadState,
    ) {
        assert_eq!(filter_leaf(data_type, stats, predicate), expected);
    }

    /// The Delta stats schema of the checkpoint's `id` column (physically `phys_id`).
    fn phys_id_stats_schema() -> StructType {
        delta_stats_schema("phys_id", DataType::LONG)
    }

    /// Writes a root of two `DataManifest` entries whose `phys_id` stats are `[1, 9]` and
    /// `[200, 300]`. The first references `low`, which the test never writes; the second
    /// references a leaf holding `high.parquet` (10 rows, `first_row_id` 1000). With
    /// `root_data_first`, the root starts with a `Data` entry for `root.parquet` (`first_row_id`
    /// 0). When `clustering` is set, each root entry stores it as its `clusteringProvider`.
    fn write_root_of_ranged_leaves(
        engine: &dyn Engine,
        low: ContentTreeNodeEntry,
        clustering: Option<&str>,
        root_data_first: bool,
    ) -> CheckpointAction {
        let high = write_leaf(
            engine,
            "metadata/high.parquet",
            &[leaf_entry("high.parquet", 100, 10, None, None, None)],
            5,
            1000,
        );
        let mut entries = vec![low, high];
        let mut stats = vec![
            x_stats(&x_full_stats(), &[1, 9, 10, 0]),
            x_stats(&x_full_stats(), &[200, 300, 10, 0]),
        ];
        if root_data_first {
            entries.insert(0, added_data_entry("root.parquet", 100, 10, 0, 1));
            stats.insert(0, x_stats(&x_full_stats(), &[500, 600, 10, 0]));
        }
        let (stats_type, stats) = match clustering {
            Some(value) => (
                content_stats_with_clustering(),
                stats
                    .into_iter()
                    .map(|s| with_clustering_stats(s, value.into()))
                    .collect(),
            ),
            None => (x_full_stats(), stats),
        };
        let location = table_root().join(ROOT_PATH).unwrap();
        let root = write_manifest_with_stats(engine, location, &entries, &stats_type, stats);
        checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap()
    }

    /// A live `DataManifest` entry referencing a leaf manifest that does not exist.
    fn missing_leaf() -> ContentTreeNodeEntry {
        let mut entry = data_manifest_entry("metadata/missing.parquet", 1, TrackingStatus::Added);
        entry.tracking = parent_tracking(Some(1), Some(5), Some(5), Some(0));
        entry
    }

    /// Reads the tree of `checkpoint` with `predicate` over `phys_id`, returning the selected
    /// `Add` rows' paths and base row IDs.
    fn read_tree_skipping(
        engine: &dyn Engine,
        checkpoint: &CheckpointAction,
        predicate: Pred,
    ) -> Result<Vec<(String, i64)>> {
        read_tree_skipping_with(engine, checkpoint, predicate, no_file_metadata())
    }

    /// Like [`read_tree_skipping`], restoring the file metadata fields `file_metadata` maps.
    fn read_tree_skipping_with(
        engine: &dyn Engine,
        checkpoint: &CheckpointAction,
        predicate: Pred,
        file_metadata: FileMetadataRead,
    ) -> Result<Vec<(String, i64)>> {
        let schema = phys_id_stats_schema();
        let stats =
            StatsRead::try_new(checkpoint, &skipping_request(&schema, predicate, "phys_id"))?;
        let ctx = ReadContext {
            stats: Some(stats),
            file_metadata,
            ..read_ctx()
        };
        let mut adds = Vec::new();
        for batch in read_add_actions_from_amt(engine, checkpoint, &ctx, None)? {
            let batch = batch?.try_into_record_batch()?;
            let add = batch.column_by_name(ADD_NAME).unwrap().as_struct();
            let paths = add.column_by_name(PATH_NAME).unwrap().as_string::<i32>();
            let base_row_ids = add.column_by_name(BASE_ROW_ID_NAME).unwrap();
            let base_row_ids = base_row_ids.as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                adds.push((paths.value(row).to_string(), base_row_ids.value(row)));
            }
        }
        Ok(adds)
    }

    /// A leaf whose root entry's stats rule out the predicate is never read: here it does not
    /// exist, so reading it fails. A root data entry or mapped file metadata must not affect leaf
    /// skipping. If all leaves are skipped, none are read.
    #[rstest]
    #[case::unmapped(no_file_metadata, None)]
    #[case::mapped(clustering_mapping, Some(LIQUID))]
    fn read_add_actions_from_amt_never_reads_skipped_leaves(
        #[case] file_metadata: fn() -> FileMetadataRead,
        #[case] clustering: Option<&str>,
        #[values(false, true)] root_data_first: bool,
    ) {
        let engine = shaped_engine(ReadShape::AsIs);
        let checkpoint =
            write_root_of_ranged_leaves(&engine, missing_leaf(), clustering, root_data_first);

        let skipped = read_tree_skipping_with(
            &engine,
            &checkpoint,
            Pred::gt(col!("phys_id"), lit(100i64)),
            file_metadata(),
        );
        let mut expected = vec![("high.parquet".to_string(), 1000)];
        if root_data_first {
            expected.insert(0, ("root.parquet".to_string(), 0));
        }
        assert_eq!(skipped.unwrap(), expected);

        let all_skipped = read_tree_skipping_with(
            &engine,
            &checkpoint,
            Pred::gt(col!("phys_id"), lit(1000i64)),
            file_metadata(),
        );
        let root_only: Vec<_> = expected
            .into_iter()
            .filter(|(path, _)| path == "root.parquet")
            .collect();
        assert_eq!(all_skipped.unwrap(), root_only);

        let read = read_tree_skipping_with(
            &engine,
            &checkpoint,
            Pred::lt(col!("phys_id"), lit(100i64)),
            file_metadata(),
        );
        assert_result_error_with_message(read, "metadata/missing.parquet");
    }

    #[test]
    fn read_add_actions_from_amt_rejects_unreadable_leaf_only_when_not_skipped() {
        let engine = SyncEngine::in_memory();
        let mut unreadable = missing_leaf();
        unreadable.manifest_info.as_mut().unwrap().format_version = 0;
        let checkpoint = write_root_of_ranged_leaves(&engine, unreadable, None, false);

        let skipped =
            read_tree_skipping(&engine, &checkpoint, Pred::gt(col!("phys_id"), lit(100i64)));
        assert_eq!(skipped.unwrap(), vec![("high.parquet".to_string(), 1000)]);

        assert_result_error_with_message(
            read_tree_skipping(&engine, &checkpoint, Pred::lt(col!("phys_id"), lit(100i64))),
            "only supports format version",
        );
    }
}
