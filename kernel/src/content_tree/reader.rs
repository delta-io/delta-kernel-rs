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
use std::sync::{Arc, LazyLock};
use std::{iter, slice};

use bytes::Bytes;
use url::Url;

use crate::actions::{ADD_NAME, ADD_SCHEMA, CheckpointAction, STATS_PARSED};
use crate::amt_path_util::{amt_location_to_add_path, amt_manifest_filemeta};
use crate::cancellation::CancellationTokenRef;
use crate::content_tree::dv_conversion::{
    ADD_DV_HELPER_SCHEMA, AddDeletionVectorColumns, add_deletion_vector_expression,
};
use crate::content_tree::file_metadata::{CLUSTERING_PROVIDER_TYPE, FileMetadataFieldIds};
use crate::content_tree::stats::{
    ManifestLevel, file_metadata_stats_field, parsed_stats_expression, projected_stats_schema,
};
use crate::content_tree::{
    AMT_FORMAT_VERSION, COLUMN_FILES, CONTENT_STATS_FIELD_NAME, CONTENT_TYPE, ColumnFile,
    ContentTreeNodeEntry, DV_INFO_COLUMNS, DataContentType, DataFileFormat, FILE_FORMAT,
    FILE_SIZE_IN_BYTES, FIRST_ROW_ID, FORMAT_VERSION, LOCATION, LOWER_BOUND, MANIFEST_DV,
    MANIFEST_INFO, MODIFIED_SNAPSHOT_ID, PARTITION_SPEC_ID, RECORD_COUNT, SEQUENCE_NUMBER, TAGS,
    TRACKING, TRACKING_COLUMNS, TRACKING_STATUS, TrackingInfo, TrackingStatus,
    struct_expr_from_schema,
};
use crate::engine_data::{
    EngineData, FilteredEngineData, FilteredRowVisitor, GetData, RowIndexIterator, RowVisitor,
    StructList, TypedGetData as _,
};
use crate::expressions::{
    ArrayData, ColumnName, Expression, ExpressionRef, MapData, PredicateRef, Scalar, expr, lit,
    null_lit,
};
use crate::mumbling::MumblingBitmap;
use crate::scan::data_skipping::DataSkippingFilter;
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, CLUSTERING_PROVIDER_NAME, DATA_CHANGE_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME,
    DELETION_VECTOR_NAME, MODIFICATION_TIME_NAME, PARTITION_VALUES_NAME, PATH_NAME, SIZE_NAME,
    TAGS_NAME,
};
use crate::schema::{
    ArrayType, ColumnNamesAndTypes, DataType, MapType, MetadataColumnSpec, SchemaRef, StructField,
    StructType, ToSchema as _,
};
use crate::table_features::column_mapping_mode;
use crate::{
    Engine, ExpressionEvaluator, FileDataReadResultIterator, FileMeta, KernelError, KernelResult,
    KernelResultIterator, Result,
};

/// Reads the `Add` actions for every live data file in an AMT checkpoint's content tree.
///
/// Reads the root manifest eagerly and returns the `Add` actions of its live `Data` entries and of
/// every live leaf manifest it references. When `ctx` reads stats with a skipping predicate, a leaf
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
/// An iterator of `Add`-action batches (schema [`ReadContext::add_schema`]) whose selection vectors
/// keep only live data files.
///
/// # Errors
/// Returns an error if a manifest cannot be read or holds a malformed or unsupported entry. Leaf
/// manifest errors may instead surface while iterating, after which every remaining leaf batch
/// also errors. A root `DataManifest` entry whose leaf is skipped is not parsed or checked for a
/// duplicate location, so whether such a malformed entry fails the read depends on the skipping
/// predicate.
pub(crate) fn read_add_actions_from_amt(
    engine: &dyn Engine,
    checkpoint: &CheckpointAction,
    ctx: &ReadContext,
    cancellation_token: Option<&CancellationTokenRef>,
) -> Result<Box<dyn KernelResultIterator<FilteredEngineData>>> {
    let table_root = &ctx.table_root;
    let root = checkpoint.root_filemeta(table_root)?;
    let schemas = ManifestReadSchema::new(ctx.content_stats());
    let converter = make_root_entry_converter(engine, ctx, schemas.root.clone())?;
    let leaf_filter = ctx
        .stats
        .as_ref()
        .and_then(|stats| stats.leaf_filter(engine, schemas.root.clone()));
    let mut root_actions = Vec::new();
    let mut leaves = LeafRefVisitor::new(table_root);
    let batches = engine
        .parquet_handler()
        .read_parquet_files_with_cancellation(
            slice::from_ref(&root),
            schemas.root.clone(),
            None,
            cancellation_token.cloned(),
        )?;
    for batch in batches {
        let batch = batch?;
        root_actions.push(converter.convert(batch.as_ref(), RemovedEntries::default())?);
        // An empty selection vector selects every row, so every leaf is read.
        let keep = match &leaf_filter {
            Some(filter) => filter.apply(batch.as_ref())?,
            None => Vec::new(),
        };
        leaves.visit_rows_of(&FilteredEngineData::try_new(batch, keep)?)?;
    }
    let leaf_actions =
        LeafToAddActions::try_new(engine, leaves.leaves, &schemas, ctx, cancellation_token)?;
    Ok(Box::new(
        root_actions.into_iter().map(Ok).chain(leaf_actions),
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
/// and row count.
pub(crate) struct StatsRead {
    /// The physical Delta stats schema: the type of `Add.stats_parsed`.
    schema: SchemaRef,
    /// The `content_stats` backing [`Self::schema`] (see [`projected_stats_schema`]), or `None`
    /// when none of its stats are recorded in `content_stats`.
    content_stats: Option<StructType>,
    /// Evaluates a root manifest entry row to its `Add.stats_parsed`.
    root_expression: ExpressionRef,
    /// Evaluates a leaf manifest entry row to its `Add.stats_parsed`. Unlike
    /// [`Self::root_expression`], it reads no `manifest_info`, which only a `DataManifest` entry
    /// carries.
    leaf_expression: ExpressionRef,
    /// The predicate leaf manifests are skipped by, or `None` to read every leaf.
    leaf_skipping: Option<LeafSkippingPredicate>,
}

/// The Delta stats to read from an AMT checkpoint's content tree as `Add.stats_parsed`, and the
/// scan predicate to skip the tree's leaf manifests by.
pub(crate) struct AmtStatsRequest<'a> {
    /// The physical Delta stats schema: the type of `Add.stats_parsed`.
    schema: &'a StructType,
    leaf_skipping: Option<LeafSkippingPredicate>,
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
        let leaf_skipping = predicate.map(|predicate| LeafSkippingPredicate {
            predicate,
            stats_columns: stats_columns.clone(),
        });
        Self {
            schema,
            leaf_skipping,
        }
    }

    /// The physical Delta stats schema: the type of `Add.stats_parsed`.
    pub(crate) fn schema(&self) -> &'a StructType {
        self.schema
    }
}

/// A scan predicate over physical column names, with the physical leaf columns whose stats can
/// rule out a leaf manifest. It does not filter the entries of a leaf that is read; those pass
/// through data skipping during log replay.
#[derive(Clone)]
struct LeafSkippingPredicate {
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
        let expression =
            |level| parsed_stats_expression(physical_schema, schema, level).map(Arc::new);
        Ok(Self {
            schema: Arc::new(schema.clone()),
            content_stats: (content_stats.num_fields() > 0).then_some(content_stats),
            root_expression: expression(ManifestLevel::Root)?,
            leaf_expression: expression(ManifestLevel::Leaf)?,
            leaf_skipping: request.leaf_skipping.clone(),
        })
    }

    /// Builds the filter deciding which root manifest entries' leaves to read, over root batches of
    /// `root_schema`, or `None` to read every leaf.
    ///
    /// A filter that cannot be built is not an error: skipping is an optimization, and the leaf's
    /// files still pass through data skipping during log replay.
    fn leaf_filter(
        &self,
        engine: &dyn Engine,
        root_schema: SchemaRef,
    ) -> Option<DataSkippingFilter> {
        let skipping = self.leaf_skipping.as_ref()?;
        // Without `content_stats` every converted stat is null, so no leaf could be ruled out.
        self.content_stats.as_ref()?;
        // Root entries' `content_stats` go through the same conversion that fills
        // `Add.stats_parsed`, so the Delta data skipping filter can evaluate them. A
        // `DataManifest` entry's stats aggregate those of the leaf's entries, and the Delta V4
        // metadata RFC requires an aggregate to be null when any entry lacks that stat, so they
        // bound every row of the leaf.
        DataSkippingFilter::new(
            engine,
            Some(skipping.predicate.clone()),
            Some(&self.schema),
            self.root_expression.clone(),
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
    /// The root entry's decoded `manifest_info.dv`: the leaf entry positions that are no longer
    /// live. `None` when absent or empty.
    manifest_dv: Option<MumblingBitmap>,
    /// The root entry's `manifest_info.format_version`: the format version the leaf was written
    /// with.
    format_version: i32,
    /// Whether the root entry carries a non-empty `column_files` list: column updates to the leaf.
    has_column_files: bool,
}

/// The columns [`LeafRef::try_from_getters`] reads, in getter order: the root entry's own fields
/// followed by [`TRACKING_COLUMNS`].
static LEAF_REF_COLUMNS: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
    let (tracking_names, tracking_types) = TRACKING_COLUMNS.as_ref();
    let names = [
        ColumnName::new([LOCATION]),
        ColumnName::new([FILE_SIZE_IN_BYTES]),
        ColumnName::new([MANIFEST_INFO, MANIFEST_DV]),
        ColumnName::new([MANIFEST_INFO, FORMAT_VERSION]),
        ColumnName::new([COLUMN_FILES]),
    ];
    let types = [
        DataType::STRING,
        DataType::LONG,
        DataType::BINARY,
        DataType::INTEGER,
        ArrayType::new(ColumnFile::to_schema(), false).into(),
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
        let manifest_dv = manifest_dv
            .map(|dv| MumblingBitmap::deserialize(Bytes::copy_from_slice(dv)))
            .transpose()
            .map_err(|e| {
                KernelError::invalid_checkpoint(format!(
                    "DataManifest entry '{}' has a malformed {MANIFEST_INFO}.{MANIFEST_DV}: {e}",
                    file_meta.location
                ))
            })?
            .filter(|dv| !dv.is_empty());
        Ok(Self {
            file_meta,
            parent_info: TrackingInfo::try_from_getters(row, tracking)?,
            manifest_dv,
            format_version: fields[3].get(row, FORMAT_VERSION)?,
            has_column_files: has_column_files(fields[4].get_struct_list(row, COLUMN_FILES)?)?,
        })
    }

    /// Rejects a leaf the read path cannot yet read: one written before Iceberg v4, or one whose
    /// parent has column files, which the read path cannot yet apply to the leaf's entries.
    fn check_readable(&self) -> KernelResult<()> {
        let location = &self.file_meta.location;
        if self.format_version != AMT_FORMAT_VERSION {
            return Err(KernelError::unsupported(format!(
                "AMT read path only supports format version {AMT_FORMAT_VERSION} leaf \
                 manifests; DataManifest entry '{location}' has {MANIFEST_INFO}.{FORMAT_VERSION} {}",
                self.format_version
            )));
        }
        if self.has_column_files {
            return Err(KernelError::unsupported(format!(
                "AMT read path does not yet support column files on a leaf manifest; \
                 DataManifest entry '{location}' has {COLUMN_FILES} set"
            )));
        }
        Ok(())
    }
}

/// Name of the leaf read's `_file` metadata column, which tags each batch with the leaf it came
/// from.
const LEAF_FILE_PATH_COLUMN: &str = "_file";

/// Name of the leaf read's row-index metadata column: each entry's position within its leaf, the
/// position a manifest deletion vector or backreference refers to.
const LEAF_ROW_INDEX_COLUMN: &str = "_row_index";

/// The schemas AMT root and leaf manifests are read with.
struct ManifestReadSchema {
    /// Root manifest read schema: [`ContentTreeNodeEntry::to_schema_with_content_stats`].
    root: SchemaRef,
    /// The entry columns of [`Self::leaf`]: [`Self::root`] without `manifest_info`, which only a
    /// `DataManifest` entry carries, while a leaf holds only `Data` entries.
    leaf_entries: SchemaRef,
    /// Leaf manifest read schema: [`Self::leaf_entries`] plus the [`LEAF_FILE_PATH_COLUMN`] and
    /// [`LEAF_ROW_INDEX_COLUMN`] metadata columns. Root entries need neither: they are never
    /// addressed by position.
    leaf: SchemaRef,
}

impl ManifestReadSchema {
    /// Builds the manifest read schemas, reading `content_stats` when given.
    fn new(content_stats: Option<StructType>) -> Self {
        let root = ContentTreeNodeEntry::to_schema_with_content_stats(content_stats);
        let leaf_entries = StructType::new_unchecked(
            root.fields()
                .filter(|field| field.name() != MANIFEST_INFO)
                .cloned(),
        );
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
        let leaf = StructType::new_unchecked(leaf_entries.fields().cloned().chain(metadata));
        Self {
            root: Arc::new(root),
            leaf_entries: Arc::new(leaf_entries),
            leaf: Arc::new(leaf),
        }
    }
}

/// Expressions for the fields of a manifest entry's `Add` whose source differs between root and
/// leaf manifests. A leaf entry inherits its row-tracking fields from its parent. Only data file
/// entries become `Add` actions, but the root stats expression also counts the rows of a
/// `DataManifest` entry, since leaf skipping evaluates it over those entries.
struct EntryFieldSources {
    /// Expression producing `Add.baseRowId`.
    base_row_id: Expression,
    /// Expression producing `Add.defaultRowCommitVersion`.
    default_row_commit_version: Expression,
    /// Expression producing `Add.stats_parsed`, or `None` when the read emits no stats.
    stats_parsed: Option<ExpressionRef>,
}

impl EntryFieldSources {
    /// Root-manifest sources: read `tracking.first_row_id` / `tracking.sequence_number` straight
    /// off the entry (a root entry carries both).
    fn root(ctx: &ReadContext) -> Self {
        Self {
            base_row_id: Expression::column([TRACKING, FIRST_ROW_ID]),
            default_row_commit_version: Expression::column([TRACKING, SEQUENCE_NUMBER]),
            stats_parsed: ctx
                .stats
                .as_ref()
                .map(|stats| stats.root_expression.clone()),
        }
    }

    /// Leaf-manifest sources: read `Add.baseRowId` from the [`FIRST_ROW_ID_HELPER`] column the
    /// leaf read assigns, and inherit a null `tracking.sequence_number` from the parent's
    /// `parent_sequence_number`.
    fn leaf(ctx: &ReadContext, parent_sequence_number: i64) -> Self {
        Self {
            base_row_id: Expression::column([FIRST_ROW_ID_HELPER]),
            default_row_commit_version: expr!(coalesce(
                path(TRACKING, SEQUENCE_NUMBER),
                lit(parent_sequence_number),
            )),
            stats_parsed: ctx
                .stats
                .as_ref()
                .map(|stats| stats.leaf_expression.clone()),
        }
    }
}

/// Column appended to a leaf entry batch holding each entry's resolved `first_row_id`; read as
/// `Add.baseRowId`.
const FIRST_ROW_ID_HELPER: &str = "_firstRowId";

/// Schema of the appended [`FIRST_ROW_ID_HELPER`] column.
static FIRST_ROW_ID_HELPER_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(StructType::new_unchecked([StructField::nullable(
        FIRST_ROW_ID_HELPER,
        DataType::LONG,
    )]))
});

/// Column appended to an entry batch holding each selected entry's `location` encoded into the
/// RFC 2396 form `Add.path` uses, or null when encoding leaves it unchanged.
const ENCODED_PATH_HELPER: &str = "_encodedPath";

/// Helper columns [`EntryConverter::convert`] appends to every entry batch: the
/// [`ADD_DV_HELPER_SCHEMA`] columns followed by [`ENCODED_PATH_HELPER`].
static ADD_HELPER_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    schema_with_helpers(
        &ADD_DV_HELPER_SCHEMA,
        &StructType::new_unchecked([StructField::nullable(ENCODED_PATH_HELPER, DataType::STRING)]),
    )
});

/// Converts content-tree entry batches into `Add`-action batches. The entry->`Add` evaluator is
/// built once, so one converter can be reused across every batch of a manifest.
struct EntryConverter {
    /// Evaluates a batch plus the [`ADD_HELPER_SCHEMA`] columns.
    evaluator: Arc<dyn ExpressionEvaluator>,
}

impl EntryConverter {
    /// Translates a content-tree entry batch into an `Add`-action batch, keeping only the rows that
    /// read as live data files.
    ///
    /// An entry becomes an `Add` when its `content_type` is [`DataContentType::Data`] and its
    /// tracking status is [live](TrackingStatus::is_live); every other entry is dropped via the
    /// returned selection vector. [`DataContentType::DataManifest`] entries are dropped too:
    /// expanding a leaf manifest into its data files is the caller's responsibility. Rows marked in
    /// `removed` are dropped without being parsed or checked.
    ///
    /// # Parameters
    /// - `entries`: a content-tree entry batch matching the converter's input schema (for a root
    ///   converter, [`ContentTreeNodeEntry::to_schema`], the columnar form produced by
    ///   [`super::builder`]).
    /// - `removed`: the entries a manifest deletion vector removes.
    ///
    /// # Returns
    /// A [`FilteredEngineData`] over an `Add`-action batch (one row per input entry, schema
    /// [`ReadContext::add_schema`]), whose selection vector keeps only the entries that read as
    /// live data files.
    ///
    /// # Errors
    /// Returns an error if an entry carries an unknown content-type or tracking-status value, if a
    /// delete manifest entry is live, if a selected (live `Data`) entry is not Parquet, has a
    /// non-zero partition spec id, carries column files, a `modified_snapshot_id`, or a deletion
    /// vector with no `Add` equivalent, if a selected entry's `location` cannot be encoded as an
    /// `Add.path` (see [`amt_location_to_add_path`]), if the evaluator fails to evaluate, or if the
    /// selection vector length exceeds the batch.
    fn convert(
        &self,
        entries: &dyn EngineData,
        removed: RemovedEntries<'_>,
    ) -> KernelResult<FilteredEngineData> {
        let mut visitor = AddSelectionVisitor {
            removed,
            selection: Vec::new(),
            deletion_vectors: AddDeletionVectorColumns::default(),
            encoded_paths: Vec::new(),
        };
        visitor.visit_rows_of(entries)?;
        let mut helper_columns = visitor.deletion_vectors.into_columns()?;
        helper_columns.push(ArrayData::try_new(
            ArrayType::new(DataType::STRING, true),
            visitor.encoded_paths,
        )?);
        let augmented = entries.append_columns(ADD_HELPER_SCHEMA.clone(), helper_columns)?;
        let actions = self.evaluator.evaluate(augmented.as_ref()).map_err(|e| {
            KernelError::generic(format!(
                "Failed to convert AMT entries to Add actions (deletion vector offset and size \
                 must fit in an i32): {e}"
            ))
        })?;
        FilteredEngineData::try_new(actions, visitor.selection)
    }
}

/// Builds an [`EntryConverter`] for an AMT root manifest's content-tree entries, read with
/// `root_schema` (see [`ManifestReadSchema::root`]).
///
/// # Parameters
/// - `engine`: provides the [`crate::EvaluationHandler`] used to build the evaluator.
/// - `ctx`: the per-read values the entry cannot supply (see [`ReadContext`]).
///
/// # Errors
/// Returns an error if the evaluator cannot be constructed.
fn make_root_entry_converter(
    engine: &dyn Engine,
    ctx: &ReadContext,
    root_schema: SchemaRef,
) -> KernelResult<EntryConverter> {
    make_entry_converter(engine, ctx, &EntryFieldSources::root(ctx), root_schema)
}

/// Converts the entry batches of one leaf manifest into `Add` actions, filling null tracking
/// fields from the root `DataManifest` entry that references the leaf and dropping the entries its
/// manifest deletion vector removes.
struct LeafReadContext {
    /// Next unassigned `first_row_id`.
    next_first_row_id: i64,
    converter: EntryConverter,
    /// The parent's manifest deletion vector over this leaf's entry positions.
    manifest_dv: Option<MumblingBitmap>,
    /// Leaf position of the next unconverted entry.
    next_position: usize,
}

impl LeafReadContext {
    /// Creates a context for the leaf referenced by a root `DataManifest` entry.
    ///
    /// # Parameters
    /// - `engine`: provides the evaluation handler for the entry->`Add` transform.
    /// - `parent`: tracking info of the root `DataManifest` entry referencing the leaf.
    /// - `manifest_dv`: the parent's manifest deletion vector, if any.
    /// - `entry_schema`: the leaf's entry columns (see [`ManifestReadSchema::leaf_entries`]).
    /// - `ctx`: the per-read values the entry cannot supply (see [`ReadContext`]).
    ///
    /// # Errors
    /// Returns an error if `parent` has a null `sequence_number` or `first_row_id`, or if the
    /// evaluator cannot be constructed.
    fn new(
        engine: &dyn Engine,
        parent: &TrackingInfo,
        manifest_dv: Option<MumblingBitmap>,
        entry_schema: &StructType,
        ctx: &ReadContext,
    ) -> KernelResult<Self> {
        // Root entries always carry explicit tracking values since nothing above them can be
        // inherited from, so a null here is a malformed root rather than a value to inherit.
        let require = |value: Option<i64>, field: &str| {
            value.ok_or_else(|| {
                KernelError::missing_data(format!(
                    "AMT parent DataManifest entry is missing required tracking field '{field}'"
                ))
            })
        };
        let parent_sequence_number = require(parent.sequence_number, SEQUENCE_NUMBER)?;
        let sources = EntryFieldSources::leaf(ctx, parent_sequence_number);
        let input_schema = schema_with_helpers(entry_schema, &FIRST_ROW_ID_HELPER_SCHEMA);
        Ok(Self {
            next_first_row_id: require(parent.first_row_id, FIRST_ROW_ID)?,
            converter: make_entry_converter(engine, ctx, &sources, input_schema)?,
            manifest_dv,
            next_position: 0,
        })
    }

    /// Converts one batch of leaf entries into an `Add`-action batch, like
    /// [`EntryConverter::convert`]. Batches must be passed in manifest order, since null
    /// `first_row_id` values are assigned, and entry positions counted, sequentially across them.
    ///
    /// Entries the manifest deletion vector removes are dropped, but they still take part in
    /// `first_row_id` assignment, so a surviving entry's row IDs do not change when an earlier
    /// entry is removed. They are validated like any other leaf entry, except that their
    /// `Add`-specific checks are skipped.
    ///
    /// # Errors
    /// Returns an error if an entry is malformed for a leaf (see [`LeafEntryVisitor`]), or any
    /// error from [`EntryConverter::convert`].
    fn convert_leaf_entries_to_add_actions(
        &mut self,
        entries: &dyn EngineData,
    ) -> KernelResult<FilteredEngineData> {
        let mask = removed_mask(self.manifest_dv.as_ref(), self.next_position, entries.len());
        let removed = RemovedEntries::new(&mask);
        // Only update `self` once the whole batch succeeds, so a failed batch leaves the cursor
        // unchanged.
        let (first_row_ids, next_first_row_id) =
            validate_and_assign_first_row_ids(entries, self.next_first_row_id)?;

        let augmented = append_helper_column(
            entries,
            &FIRST_ROW_ID_HELPER_SCHEMA,
            DataType::LONG,
            first_row_ids,
        )?;

        let filtered = self.converter.convert(augmented.as_ref(), removed)?;
        self.next_first_row_id = next_first_row_id;
        self.next_position += entries.len();
        Ok(filtered)
    }

    /// Checks, once all of the leaf's batches are converted, that the manifest deletion vector
    /// removes no position at or past the leaf's entry count.
    ///
    /// # Errors
    /// Returns an `InvalidCheckpoint` error naming `location` if the deletion vector has such a
    /// position, since it then does not describe this leaf.
    fn finish(&self, location: &str) -> KernelResult<()> {
        let Some(dv) = &self.manifest_dv else {
            return Ok(());
        };
        // Mumbling positions fit in 21 bits, so none can be at or past a larger entry count.
        let Ok(end) = u32::try_from(self.next_position) else {
            return Ok(());
        };
        match dv.iter_from(end).next() {
            Some(pos) => Err(KernelError::invalid_checkpoint(format!(
                "AMT leaf manifest '{location}' has {end} entries, but its \
                 {MANIFEST_INFO}.{MANIFEST_DV} removes position {pos}"
            ))),
            None => Ok(()),
        }
    }
}

// === Helpers ===

/// `schema` followed by the fields of `helpers`.
fn schema_with_helpers(schema: &StructType, helpers: &StructType) -> SchemaRef {
    Arc::new(StructType::new_unchecked(
        schema.fields().chain(helpers.fields()).cloned(),
    ))
}

/// Appends the nullable `data_type` column `values`, named by the single field of `schema`, to
/// `entries`.
fn append_helper_column(
    entries: &dyn EngineData,
    schema: &SchemaRef,
    data_type: DataType,
    values: Vec<Scalar>,
) -> KernelResult<Box<dyn EngineData>> {
    let column = ArrayData::try_new(ArrayType::new(data_type, true), values)?;
    entries.append_columns(schema.clone(), vec![column])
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
    /// Batches of all leaves; `None` when there are no leaves or the stream has ended.
    /// Batches may arrive in any leaf order or interleaved, but each batch must contain rows from
    /// a single leaf tagged in `_file`, with each leaf's batches and rows in file order.
    batches: Option<FileDataReadResultIterator>,
}

impl LeafToAddActions {
    /// Validates and reads `leaves` with `schemas`' leaf schemas, stopping when
    /// `cancellation_token` is cancelled.
    ///
    /// # Errors
    /// Returns an error if two leaves share a location (their batches could not be told apart), if
    /// a leaf to read cannot yet be read (see [`LeafRef::check_readable`]), if a leaf's
    /// context cannot be built (see [`LeafReadContext::new`]), or if the engine fails to start the
    /// read.
    fn try_new(
        engine: &dyn Engine,
        leaves: Vec<LeafRef>,
        schemas: &ManifestReadSchema,
        ctx: &ReadContext,
        cancellation_token: Option<&CancellationTokenRef>,
    ) -> KernelResult<Self> {
        let mut seen = HashSet::new();
        if let Some(dup) = leaves.iter().find(|l| !seen.insert(&l.file_meta.location)) {
            return Err(KernelError::invalid_checkpoint(format!(
                "AMT root manifest references leaf manifest '{}' more than once",
                dup.file_meta.location
            )));
        }
        let (pending, files): (HashMap<_, _>, Vec<_>) = leaves
            .into_iter()
            .map(|leaf| {
                leaf.check_readable()?;
                let location = leaf.file_meta.location.to_string();
                let context = LeafReadContext::new(
                    engine,
                    &leaf.parent_info,
                    leaf.manifest_dv,
                    &schemas.leaf_entries,
                    ctx,
                )
                .map_err(|e| match e {
                    KernelError::MissingData(msg) => {
                        KernelError::missing_data(format!("{msg} (leaf manifest '{location}')"))
                    }
                    e => e,
                })?;
                Ok(((location, context), leaf.file_meta))
            })
            .collect::<KernelResult<_>>()?;
        let batches = if files.is_empty() {
            None
        } else {
            Some(
                engine
                    .parquet_handler()
                    .read_parquet_files_with_cancellation(
                        &files,
                        schemas.leaf.clone(),
                        None,
                        cancellation_token.cloned(),
                    )?,
            )
        };
        Ok(Self { pending, batches })
    }

    /// Converts a batch using the context of the leaf named by its `_file` value.
    fn convert_to_add_actions(
        &mut self,
        batch: &dyn EngineData,
    ) -> KernelResult<FilteredEngineData> {
        let file = file_path_of(batch)?;
        let Some(context) = self.pending.get_mut(&file) else {
            return Err(KernelError::internal_error(format!(
                "AMT leaf manifest batch from '{file}' matches no remaining leaf manifest"
            )));
        };
        // TODO(#3263): leaf batches also carry the `_file` and `_row_index` metadata columns, which
        // the leaf converter's input schema does not declare.
        context.convert_leaf_entries_to_add_actions(batch)
    }
}

impl Iterator for LeafToAddActions {
    type Item = KernelResult<FilteredEngineData>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let Some(next) = self.batches.as_mut()?.next() else {
                // Dropping the batches fuses the iterator, including after a finish error.
                // Sort by location so the first error is deterministic when multiple leaves fail.
                self.batches = None;
                let mut pending: Vec<_> = self.pending.drain().collect();
                pending.sort_by(|(a, _), (b, _)| a.cmp(b));
                let result = pending
                    .into_iter()
                    .try_for_each(|(location, context)| context.finish(&location));
                return result.err().map(Err);
            };
            let result = match next {
                // An empty batch carries no `_file` to group by, and no actions.
                Ok(batch) if batch.is_empty() => continue,
                Ok(batch) => self.convert_to_add_actions(batch.as_ref()),
                Err(e) => Err(e),
            };
            // Fail every later batch rather than convert it with stale `first_row_id` values.
            if result.is_err() {
                self.pending.clear();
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

/// Shared constructor for [`EntryConverter`]: builds the entry->`Add` transform (with the caller's
/// [`EntryFieldSources`]) and its evaluator.
///
/// `input_schema` is the schema of the batches passed to [`EntryConverter::convert`] -- the entry
/// schema for a root batch, or an augmented schema when a caller appends helper columns. The
/// transform evaluates against it plus the [`ADD_HELPER_SCHEMA`] columns `convert` appends.
fn make_entry_converter(
    engine: &dyn Engine,
    ctx: &ReadContext,
    sources: &EntryFieldSources,
    input_schema: SchemaRef,
) -> KernelResult<EntryConverter> {
    let output_type = DataType::from(ctx.add_schema().as_ref().clone());
    let expr = build_entry_to_add_expression(ctx, sources)?;
    let evaluator = engine.evaluation_handler().new_expression_evaluator(
        schema_with_helpers(&input_schema, &ADD_HELPER_SCHEMA),
        Arc::new(expr),
        output_type,
    )?;
    Ok(EntryConverter { evaluator })
}

/// Validates each leaf entry and resolves its `first_row_id`, starting from `seed`. Returns the
/// per-row values and the next unassigned row ID.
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
fn validate_and_assign_first_row_ids(
    entries: &dyn EngineData,
    seed: i64,
) -> KernelResult<(Vec<Scalar>, i64)> {
    let mut visitor = LeafEntryVisitor::new(seed);
    visitor.visit_rows_of(entries)?;
    Ok((visitor.first_row_ids, visitor.next_first_row_id))
}

/// Builds the transform mapping a [`ContentTreeNodeEntry`] row to a `{ add: Add }` struct matching
/// [`ReadContext::add_schema`].
///
/// `ctx` supplies the fields the AMT entry cannot; `sources` supplies the fields
/// whose derivation differs between root and leaf entries.
fn build_entry_to_add_expression(
    ctx: &ReadContext,
    sources: &EntryFieldSources,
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
            n if n == BASE_ROW_ID_NAME => sources.base_row_id.clone(),
            n if n == DEFAULT_ROW_COMMIT_VERSION_NAME => sources.default_row_commit_version.clone(),
            n if n == STATS_PARSED => sources.stats_parsed.as_deref()?.clone(),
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

/// Builds the selection vector picking the entries that become `Add` actions: a live
/// ([`TrackingStatus::is_live`]) [`DataContentType::Data`] entry that no manifest deletion vector
/// removes is selected; any other entry is not.
///
/// Removed entries are dropped before they are parsed. Fails closed on the remaining entries the
/// read path cannot yet represent as an `Add`, rather than silently dropping or mis-translating
/// them:
/// - a live delete manifest entry, since dropping it would read the rows it deletes back as live;
/// - a selected entry that is not Parquet or has a non-zero partition spec id;
/// - a selected entry that carries column files, whose updated values a plain `Add` would drop;
/// - a selected entry whose deletion vector has no
///   [`DeletionVectorDescriptor`](crate::actions::deletion_vector::DeletionVectorDescriptor)
///   equivalent.
///
/// Alongside, it encodes each selected entry's raw `location` (see [`amt_location_to_add_path`])
/// into [`ENCODED_PATH_HELPER`] values: the encoded path when encoding changes it, else null.
struct AddSelectionVisitor<'r> {
    removed: RemovedEntries<'r>,
    selection: Vec<bool>,
    /// The helper columns `Add.deletionVector` is built from, with a row for every entry: only a
    /// selected entry's deletion vector is kept.
    deletion_vectors: AddDeletionVectorColumns,
    encoded_paths: Vec<Scalar>,
}

/// Index of the first [`DV_INFO_COLUMNS`] getter in [`AddSelectionVisitor`]'s getters, which end
/// with them.
const ADD_SELECTION_DV_START: usize = 7;

impl RowVisitor for AddSelectionVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            let names: [ColumnName; ADD_SELECTION_DV_START] = [
                ColumnName::new([CONTENT_TYPE]),
                ColumnName::new([TRACKING, TRACKING_STATUS]),
                ColumnName::new([LOCATION]),
                ColumnName::new([FILE_FORMAT]),
                ColumnName::new([PARTITION_SPEC_ID]),
                ColumnName::new([TRACKING, MODIFIED_SNAPSHOT_ID]),
                ColumnName::new([COLUMN_FILES]),
            ];
            let types: [DataType; ADD_SELECTION_DV_START] = [
                DataType::INTEGER,
                DataType::INTEGER,
                DataType::STRING,
                DataType::STRING,
                DataType::INTEGER,
                DataType::LONG,
                ArrayType::new(ColumnFile::to_schema(), false).into(),
            ];
            let (dv_names, dv_types) = DV_INFO_COLUMNS.as_ref();
            let names = names.into_iter().chain(dv_names.iter().cloned());
            let types = types.into_iter().chain(dv_types.iter().cloned());
            (names.collect(), types.collect()).into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.selection.reserve(row_count);
        self.encoded_paths.reserve(row_count);
        for row in 0..row_count {
            // `selection` holds one flag per row visited so far, so its length is this row's index.
            if self.removed.contains(self.selection.len()) {
                self.deletion_vectors.push_null();
                self.selection.push(false);
                self.encoded_paths.push(Scalar::Null(DataType::STRING));
                continue;
            }
            let content_type = DataContentType::try_from_repr(getters[0].get(row, CONTENT_TYPE)?)?;
            let status = TrackingStatus::try_from_repr(getters[1].get(row, TRACKING_STATUS)?)?;
            let location: &str = getters[2].get(row, LOCATION)?;
            let selected = match content_type {
                DataContentType::Data => status.is_live(),
                DataContentType::DataManifest => false,
                DataContentType::DeleteManifest => {
                    if status.is_live() {
                        return Err(KernelError::unsupported(format!(
                            "AMT read path does not yet support live \
                             {content_type:?} entry '{location}'"
                        )));
                    }
                    false
                }
            };
            let encoded_path = if selected {
                check_selected_entry(row, location, getters, &mut self.deletion_vectors)?;
                match amt_location_to_add_path(location)? {
                    Cow::Owned(path) => Some(path),
                    Cow::Borrowed(_) => None,
                }
            } else {
                self.deletion_vectors.push_null();
                None
            };
            self.selection.push(selected);
            self.encoded_paths.push(encoded_path.into());
        }
        Ok(())
    }
}

/// Collects a [`LeafRef`] for every live `DataManifest` entry of the root-manifest entry batches
/// it visits, in row order across batches. Deselected rows, whose leaves are skipped, are not
/// parsed. Non-live `DataManifest` entries and all other entries are skipped too.
struct LeafRefVisitor<'u> {
    /// The table root URL relative leaf locations resolve against.
    table_root: &'u Url,
    leaves: Vec<LeafRef>,
}

impl<'u> LeafRefVisitor<'u> {
    fn new(table_root: &'u Url) -> Self {
        Self {
            table_root,
            leaves: Vec::new(),
        }
    }
}

impl FilteredRowVisitor for LeafRefVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            let (names, types) = LEAF_REF_COLUMNS.as_ref();
            let names = iter::once(ColumnName::new([CONTENT_TYPE])).chain(names.iter().cloned());
            let types = iter::once(DataType::INTEGER).chain(types.iter().cloned());
            (names.collect(), types.collect()).into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> KernelResult<()> {
        // `tracking.status` is the first tracking column; check it before parsing the rest of the
        // row.
        let status_index = tracking_start(getters);
        for row in rows {
            let content_type = DataContentType::try_from_repr(getters[0].get(row, CONTENT_TYPE)?)?;
            if content_type != DataContentType::DataManifest {
                continue;
            }
            let status = getters[status_index].get(row, TRACKING_STATUS)?;
            if !TrackingStatus::try_from_repr(status)?.is_live() {
                continue;
            }
            let leaf = LeafRef::try_from_getters(row, &getters[1..], self.table_root)?;
            self.leaves.push(leaf);
        }
        Ok(())
    }
}

/// Rejects a selected (live `Data`) entry carrying a field the read path cannot yet translate into
/// its `Add`, and appends its deletion vector to `deletion_vectors`. `getters` is
/// [`AddSelectionVisitor`]'s column order.
fn check_selected_entry<'a>(
    row: usize,
    location: &str,
    getters: &[&'a dyn GetData<'a>],
    deletion_vectors: &mut AddDeletionVectorColumns,
) -> KernelResult<()> {
    let file_format: &str = getters[3].get(row, FILE_FORMAT)?;
    let parquet = DataFileFormat::Parquet.name();
    if !file_format.eq_ignore_ascii_case(parquet) {
        return Err(KernelError::unsupported(format!(
            "AMT read path only supports {parquet} data files; entry '{location}' \
             has file format '{file_format}'"
        )));
    }
    let spec_id: Option<i32> = getters[4].get_opt(row, PARTITION_SPEC_ID)?;
    if let Some(spec_id) = spec_id.filter(|&id| id != 0) {
        return Err(KernelError::unsupported(format!(
            "AMT read path does not yet support partition specs; entry \
             '{location}' has {PARTITION_SPEC_ID} {spec_id}"
        )));
    }
    let has_deletion_vector = deletion_vectors.try_push(row, &getters[ADD_SELECTION_DV_START..])?;
    let unsupported_modification = |field: &str| {
        KernelError::unsupported(format!(
            "AMT read path does not yet support a live entry with column files or an \
             unrecognized modification (entry '{location}' has non-null '{field}')"
        ))
    };
    if has_column_files(getters[6].get_struct_list(row, COLUMN_FILES)?)? {
        return Err(unsupported_modification(COLUMN_FILES));
    }
    // A modification is the only reason to set `modified_snapshot_id`, and a deletion vector is the
    // only one this path recognizes, so a DV-less entry carrying one has an unrecognized
    // modification.
    let modified_snapshot_id: Option<i64> = getters[5].get_opt(row, MODIFIED_SNAPSHOT_ID)?;
    if modified_snapshot_id.is_some() && !has_deletion_vector {
        return Err(unsupported_modification(MODIFIED_SNAPSHOT_ID));
    }
    Ok(())
}

/// The entries of one leaf batch that the leaf's manifest deletion vector removes, as a per-row
/// mask. Rows past the end of the mask are not removed, so the default (empty) mask removes none.
#[derive(Clone, Copy, Default)]
struct RemovedEntries<'a> {
    mask: &'a [bool],
}

impl<'a> RemovedEntries<'a> {
    /// Wraps a mask built by [`removed_mask`].
    fn new(mask: &'a [bool]) -> Self {
        Self { mask }
    }

    /// Whether the batch's row `row` is removed.
    fn contains(&self, row: usize) -> bool {
        self.mask.get(row) == Some(&true)
    }
}

/// Marks the rows of a `len`-row leaf batch, whose first row is at leaf position `start`, that
/// `manifest_dv` removes. Returns an empty mask (removing none) when there is no DV.
fn removed_mask(manifest_dv: Option<&MumblingBitmap>, start: usize, len: usize) -> Vec<bool> {
    let Some(dv) = manifest_dv else {
        return Vec::new();
    };
    // Mumbling positions fit in 21 bits, so a batch starting past `u32::MAX` has none removed.
    let Ok(first) = u32::try_from(start) else {
        return Vec::new();
    };
    let end = start + len;
    let mut mask = vec![false; len];
    for pos in dv
        .iter_from(first)
        .map(|pos| pos as usize)
        .take_while(|&pos| pos < end)
    {
        mask[pos - start] = true;
    }
    mask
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

/// Visitor behind [`validate_and_assign_first_row_ids`].
///
/// Errors if a leaf entry is not `Data`, has an unknown status, is live and non-`Added` with a null
/// `sequence_number`, or is live with a null `first_row_id` and a negative `record_count`, or if
/// assignment overflows `i64`.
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
                    ColumnName::new([TRACKING, SEQUENCE_NUMBER]),
                    ColumnName::new([CONTENT_TYPE]),
                    ColumnName::new([LOCATION]),
                ],
                vec![
                    DataType::LONG,
                    DataType::LONG,
                    DataType::INTEGER,
                    DataType::LONG,
                    DataType::INTEGER,
                    DataType::STRING,
                ],
            )
                .into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.first_row_ids.reserve(row_count);
        for row in 0..row_count {
            // A leaf manifest holds only data file entries.
            let content_type = DataContentType::try_from_repr(getters[4].get(row, CONTENT_TYPE)?)?;
            if content_type != DataContentType::Data {
                let location: &str = getters[5].get(row, LOCATION)?;
                return Err(KernelError::generic(format!(
                    "AMT leaf manifest entry '{location}' has content type {content_type:?}; \
                     leaf manifests may only contain Data entries"
                )));
            }
            let status = TrackingStatus::try_from_repr(getters[2].get(row, TRACKING_STATUS)?)?;
            // Only `Added` entries inherit `sequence_number`, so a live non-`Added` entry without
            // one is malformed even if the manifest deletion vector removes it.
            // Non-live entries never become an `Add`, so they are not checked.
            let sequence_number: Option<i64> = getters[3].get_opt(row, SEQUENCE_NUMBER)?;
            if status.is_live() && status != TrackingStatus::Added && sequence_number.is_none() {
                return Err(KernelError::missing_data(format!(
                    "AMT content-tree live non-Added leaf entry has a null '{SEQUENCE_NUMBER}'"
                )));
            }
            // Unlike `sequence_number`, a null `first_row_id` is inherited by every live entry, so
            // an `Existing` file of an upgraded table is assigned row IDs. Assignment runs before
            // the manifest deletion vector is applied, so removing an entry never shifts the IDs
            // of later entries.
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
    use crate::Error;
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
    use crate::engine::DelegatingEngine;
    use crate::engine::arrow_conversion::TryFromArrow as _;
    use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
    use crate::engine::sync::SyncEngine;
    use crate::expressions::{Predicate as Pred, StructData, col};
    use crate::scan::state::DvInfo;
    use crate::schema::{StructType, schema_ref};
    use crate::unit_test_utils::adaptive_metadata_fixtures::checkpoint_action_with_root;
    use crate::unit_test_utils::shaped_parquet::{self, ReadShape};
    use crate::unit_test_utils::{TestCancellationToken, assert_result_error_with_message};

    /// The leaf entry columns of a read without stats (see [`ManifestReadSchema::leaf_entries`]).
    static LEAF_ENTRIES: LazyLock<SchemaRef> =
        LazyLock::new(|| ManifestReadSchema::new(None).leaf_entries);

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

    /// Builds a root converter and runs it over a single batch.
    fn convert_root_entries_to_add_actions(
        engine: &dyn Engine,
        entries: &dyn EngineData,
        ctx: &ReadContext,
    ) -> KernelResult<FilteredEngineData> {
        let root_schema = ManifestReadSchema::new(ctx.content_stats()).root;
        make_root_entry_converter(engine, ctx, root_schema)?
            .convert(entries, RemovedEntries::default())
    }

    /// Runs the read path over `entries`.
    fn convert(entries: &[ContentTreeNodeEntry]) -> KernelResult<FilteredEngineData> {
        let engine = SyncEngine::new();
        convert_root_entries_to_add_actions(
            &engine,
            entry_batch(&engine, entries).as_ref(),
            &read_ctx(),
        )
    }

    /// Runs the read path over `entries` and returns its selection vector.
    fn selection_of(entries: &[ContentTreeNodeEntry]) -> Vec<bool> {
        convert(entries).unwrap().selection_vector().to_vec()
    }

    /// Runs the read path over a single already-encoded entry row.
    fn convert_struct(entry: StructData) -> KernelResult<FilteredEngineData> {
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

    /// Collects the leaf references of `batches`, visiting each as its own root entry batch with
    /// every row selected.
    fn collect_leaf_refs(batches: &[&[ContentTreeNodeEntry]]) -> KernelResult<Vec<LeafRef>> {
        let engine = SyncEngine::new();
        let table_root = Url::parse("memory:///table/").unwrap();
        let mut visitor = LeafRefVisitor::new(&table_root);
        for entries in batches {
            let batch = FilteredEngineData::with_all_rows_selected(entry_batch(&engine, entries));
            visitor.visit_rows_of(&batch)?;
        }
        Ok(visitor.leaves)
    }

    #[rstest]
    #[case::relative("metadata/leaf.parquet", "memory:///table/metadata/leaf.parquet")]
    #[case::absolute("s3://bucket/leaf.parquet", "s3://bucket/leaf.parquet")]
    fn leaf_ref_resolves_location_against_table_root(
        #[case] location: &str,
        #[case] expected: &str,
    ) {
        let entry = data_manifest_entry(location, 42, TrackingStatus::Existing);
        let leaves = collect_leaf_refs(&[&[entry]]).unwrap();
        assert_eq!(leaves[0].file_meta.location.as_str(), expected);
        assert_eq!(leaves[0].file_meta.size, 42);
    }

    #[rstest]
    #[case::no_dv(None, None)]
    #[case::empty_dv(Some(mumbling_bitmap(&[])), None)]
    #[case::dv(Some(mumbling_bitmap(&[2, 17, 300])), Some(vec![2, 17, 300]))]
    fn leaf_ref_carries_parent_fields(
        #[case] dv: Option<Bytes>,
        #[case] expected_positions: Option<Vec<u32>>,
    ) {
        let mut entry = data_manifest_entry("leaf.parquet", 1, TrackingStatus::Existing);
        entry.manifest_info = Some(ManifestInfo {
            format_version: 9,
            dv,
            ..Default::default()
        });
        let leaf = collect_leaf_refs(&[&[entry.clone()]])
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(leaf.parent_info, entry.tracking);
        let positions = leaf.manifest_dv.map(|dv| dv.iter().collect::<Vec<_>>());
        assert_eq!(positions, expected_positions);
        assert_eq!(leaf.format_version, 9);
    }

    #[test]
    fn leaf_ref_rejects_wrong_getter_count() {
        let table_root = Url::parse("memory:///table/").unwrap();
        assert_result_error_with_message(
            LeafRef::try_from_getters(0, &[], &table_root),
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

        let leaves: Vec<_> = collect_leaf_refs(&[&first, &[], &second])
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
    #[case::unknown_content_type(&[CONTENT_TYPE], Scalar::Integer(9), "content type value: 9")]
    #[case::unknown_status(&[TRACKING, TRACKING_STATUS], Scalar::Integer(9), "status value: 9")]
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
        let table_root = Url::parse("memory:///table/").unwrap();
        let entry = data_manifest_entry("leaf.parquet", 1, TrackingStatus::Existing);
        let batch = struct_batch(&engine, &[with_field(&entry.into(), path, value)]);
        let mut visitor = LeafRefVisitor::new(&table_root);
        assert_result_error_with_message(
            visitor.visit_rows_of(&FilteredEngineData::with_all_rows_selected(batch)),
            message,
        );
    }

    /// A deselected row's leaf is skipped, so the row is not parsed: its malformed size does not
    /// fail the visit.
    #[test]
    fn leaf_ref_visitor_does_not_parse_deselected_rows() {
        let engine = SyncEngine::new();
        let table_root = Url::parse("memory:///table/").unwrap();
        let entries = [
            data_manifest_entry("skipped.parquet", -1, TrackingStatus::Added),
            data_manifest_entry("read.parquet", 1, TrackingStatus::Added),
        ];
        let batch = FilteredEngineData::try_new(entry_batch(&engine, &entries), vec![false, true]);
        let mut visitor = LeafRefVisitor::new(&table_root);
        visitor.visit_rows_of(&batch.unwrap()).unwrap();
        let locations: Vec<_> = visitor
            .leaves
            .iter()
            .map(|leaf| leaf.file_meta.location.as_str())
            .collect();
        assert_eq!(locations, ["memory:///table/read.parquet"]);
    }

    // === Manifest read schemas ===

    #[rstest]
    fn manifest_read_schema_adds_content_stats_and_leaf_metadata_columns(
        #[values(false, true)] with_stats: bool,
    ) {
        let content_stats = with_stats.then(x_upper_bound_stats);
        let schemas = ManifestReadSchema::new(content_stats.clone());

        let root = ContentTreeNodeEntry::to_schema_with_content_stats(content_stats);
        assert_eq!(*schemas.root, root);
        let root_without_manifest_info: Vec<_> = root
            .fields()
            .filter(|field| field.name() != MANIFEST_INFO)
            .collect();
        assert_eq!(root_without_manifest_info.len(), root.num_fields() - 1);
        assert_eq!(
            schemas.leaf_entries.fields().collect::<Vec<_>>(),
            root_without_manifest_info
        );
        let leaf: Vec<_> = schemas.leaf.fields().collect();
        let (entries, metadata) = leaf.split_at(leaf.len() - 2);
        assert_eq!(entries, root_without_manifest_info);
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
        let schemas = ManifestReadSchema::new(None);

        let batches: Vec<RecordBatch> = engine
            .parquet_handler()
            .read_parquet_files(slice::from_ref(&file), schemas.leaf.clone(), None)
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

    /// An in-memory engine whose parquet reads are reshaped per `shape`.
    fn shaped_engine(shape: ReadShape) -> DelegatingEngine {
        shaped_parquet::engine(Arc::new(SyncEngine::in_memory()), shape)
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

    /// Reads `checkpoint`'s content tree, returning each batch's selected `Add` rows.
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
            .map(|batch| filtered_to_batch(batch?).try_into_record_batch())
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
        let empty_leaf = write_leaf(&engine, "metadata/empty.parquet", &[], 6, 5000);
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
        // base row ID 9000 and DV removing index 0) plus an empty leaf in between.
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
            &[with_manifest_dv(a, &[1]), empty, with_manifest_dv(b, &[0])],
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
        let mut actions = LeafToAddActions {
            pending: HashMap::from([(
                leaf,
                LeafReadContext::new(&engine, &valid_parent(), None, &LEAF_ENTRIES, &read_ctx())
                    .unwrap(),
            )]),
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
        let batch = |file: Scalar| {
            let entries = entry_batch(
                &engine,
                &[leaf_entry("data.parquet", 1, 10, None, None, None)],
            );
            let schema = schema_ref! { nullable LEAF_FILE_PATH_COLUMN: STRING };
            append_helper_column(entries.as_ref(), &schema, DataType::STRING, vec![file]).unwrap()
        };
        let error = match bad_file {
            Some(file) => Ok(batch(file)),
            None if cancelled => Err(KernelError::Cancelled),
            None => Err(KernelError::generic("read error")),
        };
        let contexts = [a, b].map(|file| {
            (
                file.to_string(),
                LeafReadContext::new(&engine, &valid_parent(), None, &LEAF_ENTRIES, &read_ctx())
                    .unwrap(),
            )
        });
        let mut actions = LeafToAddActions {
            pending: HashMap::from(contexts),
            batches: Some(Box::new(
                vec![
                    Ok(batch(a.into())),
                    error,
                    Ok(batch(b.into())),
                    Ok(batch(a.into())),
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
        "has manifest_info.format_version 0"
    )]
    #[case::column_files(
        |leaf: &mut ContentTreeNodeEntry| leaf.column_files = Some(vec![test_column_file()]),
        "has column_files set"
    )]
    fn read_add_actions_from_amt_rejects_unreadable_leaf(
        #[case] edit_parent: fn(&mut ContentTreeNodeEntry),
        #[case] message: &str,
    ) {
        let engine = SyncEngine::in_memory();
        let mut leaf = write_leaf(&engine, "metadata/leaf.parquet", &[], 5, 100);
        edit_parent(&mut leaf);
        let checkpoint = write_root(&engine, &[leaf]);
        let err = read_tree(&engine, &checkpoint).unwrap_err().to_string();
        assert!(err.contains(message), "{err}");
        assert!(
            err.contains("'memory:///table/metadata/leaf.parquet'"),
            "{err}"
        );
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
        let without_dv = write_leaf(
            &engine,
            "metadata/without_dv.parquet",
            &[leaf_entry("g.parquet", 700, 7, None, None, None)],
            7,
            20000,
        );
        let checkpoint = write_root(
            &engine,
            &[
                with_manifest_dv(with_dv, &[1, 3]),
                with_manifest_dv(second_with_dv, &[0]),
                without_dv,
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
    #[case::unrepresentable_deletion_vector(|e: &mut ContentTreeNodeEntry| {
        e.deletion_vector = Some(DeletionVectorInfo {
            size_in_bytes: 7,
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

    #[rstest]
    #[case::first_leaf(&[0, 2], &[], "'memory:///table/metadata/first.parquet' has 2 entries")]
    #[case::last_leaf(&[], &[1], "'memory:///table/metadata/last.parquet' has 1 entries")]
    fn read_add_actions_from_amt_rejects_manifest_dv_position_past_leaf_end(
        #[values(ReadShape::AsIs, ReadShape::Split)] shape: ReadShape,
        #[case] first_dv: &[u32],
        #[case] last_dv: &[u32],
        #[case] message: &str,
    ) {
        let engine = shaped_engine(shape);
        let first = write_leaf(
            &engine,
            "metadata/first.parquet",
            &[
                leaf_entry("a.parquet", 100, 10, None, None, None),
                leaf_entry("b.parquet", 200, 20, None, None, None),
            ],
            5,
            1000,
        );
        let last = write_leaf(
            &engine,
            "metadata/last.parquet",
            &[leaf_entry("c.parquet", 300, 30, None, None, None)],
            6,
            2000,
        );
        let checkpoint = write_root(
            &engine,
            &[
                with_manifest_dv(first, first_dv),
                with_manifest_dv(last, last_dv),
            ],
        );
        assert_result_error_with_message(read_tree(&engine, &checkpoint), message);
    }

    #[test]
    fn read_add_actions_from_amt_rejects_manifest_dv_on_empty_leaf() {
        let engine = SyncEngine::in_memory();
        let leaf = write_leaf(&engine, "metadata/leaf.parquet", &[], 5, 100);
        let checkpoint = write_root(&engine, &[with_manifest_dv(leaf, &[0])]);
        assert_result_error_with_message(
            read_tree(&engine, &checkpoint),
            "'memory:///table/metadata/leaf.parquet' has 0 entries, but its manifest_info.dv \
             removes position 0",
        );
    }

    #[rstest]
    #[case::empty_leaf(false, true, "metadata/empty.parquet' has 0 entries")]
    #[case::populated_leaf(true, false, "metadata/a.parquet' has 2 entries")]
    #[case::both_leaves_deterministic(true, true, "metadata/a.parquet' has 2 entries")]
    fn leaf_actions_finish_all_unordered_leaves_at_eof(
        #[values(ReadShape::Reverse, ReadShape::Interleave)] shape: ReadShape,
        #[case] invalid_a: bool,
        #[case] invalid_empty: bool,
        #[case] message: &str,
    ) {
        // GIVEN: two populated leaves, one empty leaf, and one skipped missing leaf, with
        // out-of-bounds manifest DVs attached according to the test case.
        let engine = shaped_engine(shape);
        let a = write_leaf(
            &engine,
            "metadata/a.parquet",
            &[
                leaf_entry("a0.parquet", 1, 1, None, None, None),
                leaf_entry("a1.parquet", 1, 1, None, None, None),
            ],
            5,
            100,
        );
        let empty = write_leaf(&engine, "metadata/empty.parquet", &[], 6, 200);
        let b = write_leaf(
            &engine,
            "metadata/b.parquet",
            &[
                leaf_entry("b0.parquet", 1, 1, None, None, None),
                leaf_entry("b1.parquet", 1, 1, None, None, None),
            ],
            7,
            300,
        );
        let a = if invalid_a {
            with_manifest_dv(a, &[2])
        } else {
            a
        };
        let empty = if invalid_empty {
            with_manifest_dv(empty, &[0])
        } else {
            empty
        };
        let skipped = missing_leaf();
        let batch = entry_batch(&engine, &[a, skipped, empty, b]);
        let filtered = FilteredEngineData::try_new(batch, vec![true, false, true, true]).unwrap();
        let table_root = table_root();
        let mut visitor = LeafRefVisitor::new(&table_root);
        visitor.visit_rows_of(&filtered).unwrap();

        // WHEN: all leaf batches are consumed in reversed or interleaved order until EOF.
        let mut actions = LeafToAddActions::try_new(
            &engine,
            visitor.leaves,
            &ManifestReadSchema::new(None),
            &read_ctx(),
            None,
        )
        .unwrap();
        let mut paths = Vec::new();
        loop {
            match actions.next().unwrap() {
                Ok(batch) => {
                    let batch = filtered_to_batch(batch).try_into_record_batch().unwrap();
                    paths.extend(action_paths(&batch, ADD_NAME));
                }
                Err(e) => {
                    assert!(e.to_string().contains(message), "{e}");
                    break;
                }
            }
        }

        // THEN: all live entries were emitted before EOF, the deterministic finish error surfaced
        // at EOF, pending contexts were drained, and the iterator fused.
        paths.sort();
        assert_eq!(
            paths,
            ["a0.parquet", "a1.parquet", "b0.parquet", "b1.parquet"]
        );
        assert!(actions.pending.is_empty());
        assert!(actions.next().is_none());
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
    fn leaf_actions_reject_duplicate_locations_only_for_selected_leaves(
        #[values(false, true)] first_selected: bool,
        #[values(false, true)] second_selected: bool,
    ) {
        // GIVEN: two references to the same leaf with independent selections.
        let engine = SyncEngine::in_memory();
        let leaf = write_leaf(&engine, "metadata/leaf.parquet", &[], 5, 100);
        let batch = entry_batch(&engine, &[leaf.clone(), leaf]);
        let filtered =
            FilteredEngineData::try_new(batch, vec![first_selected, second_selected]).unwrap();
        let table_root = table_root();
        let mut visitor = LeafRefVisitor::new(&table_root);
        visitor.visit_rows_of(&filtered).unwrap();

        // WHEN: preparing the selected leaves for reading.
        let result = LeafToAddActions::try_new(
            &engine,
            visitor.leaves,
            &ManifestReadSchema::new(None),
            &read_ctx(),
            None,
        );

        // THEN: duplicate locations are rejected only when both references are selected.
        if first_selected && second_selected {
            assert_result_error_with_message(result, "references leaf manifest");
        } else {
            assert!(result.is_ok());
        }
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
        let out = filtered_to_batch(
            convert_root_entries_to_add_actions(
                &engine,
                entry_batch(&engine, &entries).as_ref(),
                &read_ctx(),
            )
            .unwrap(),
        );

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
        let root_schema = ManifestReadSchema::new(None).root;
        let converter = make_root_entry_converter(&engine, &read_ctx(), root_schema).unwrap();
        let mut deleted = added_data_entry("deleted.parquet", 1, 1, 0, 0);
        deleted.tracking.status = TrackingStatus::Deleted;
        let batches = [
            vec![added_data_entry("a.parquet", 100, 10, 0, 5)],
            vec![deleted, added_data_entry("b.parquet", 200, 20, 10, 6)],
        ];
        let expected = [
            (vec![true], expected_add_row("a.parquet", 100, 0, 5)),
            (vec![false, true], expected_add_row("b.parquet", 200, 10, 6)),
        ];

        for (entries, (selection, row)) in batches.iter().zip(expected) {
            let filtered = converter
                .convert(
                    entry_batch(&engine, entries).as_ref(),
                    RemovedEntries::default(),
                )
                .unwrap();
            assert_eq!(filtered.selection_vector(), selection.as_slice());
            assert_eq!(
                filtered_to_batch(filtered).try_into_record_batch().unwrap(),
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
        let out = filtered_to_batch(
            convert_root_entries_to_add_actions(
                &engine,
                entry_batch(&engine, &entries).as_ref(),
                &read_ctx(),
            )
            .unwrap(),
        )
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

        let filtered = convert_root_entries_to_add_actions(
            &engine,
            entry_batch(&engine, &[deleted, manifest, live]).as_ref(),
            &read_ctx(),
        )
        .unwrap();
        assert_eq!(filtered.selection_vector(), &[false, false, true]);

        let out = filtered_to_batch(filtered);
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
    fn selects_only_live_data_entries(#[case] status: TrackingStatus, #[case] kept: bool) {
        let mut entry = added_data_entry("f.parquet", 10, 5, 0, 1);
        entry.tracking.status = status;
        assert_eq!(selection_of(&[entry]), [kept]);
    }

    #[rstest]
    fn live_data_manifest_entry_is_dropped(
        #[values(TrackingStatus::Existing, TrackingStatus::Added)] status: TrackingStatus,
    ) {
        let mut entry = added_data_entry("manifest.parquet", 1, 1, 0, 0);
        entry.content_type = DataContentType::DataManifest;
        entry.manifest_info = Some(ManifestInfo::default());
        entry.tracking.status = status;
        assert_eq!(selection_of(&[entry]), [false]);
    }

    #[rstest]
    fn live_delete_manifest_entry_errors(
        #[values(TrackingStatus::Existing, TrackingStatus::Added)] status: TrackingStatus,
    ) {
        let mut entry = added_data_entry("deletes.parquet", 1, 1, 0, 0);
        entry.content_type = DataContentType::DeleteManifest;
        entry.tracking.status = status;
        let result = convert(&[entry]);
        assert_result_error_with_message(result, "live DeleteManifest entry");
    }

    /// A dropped entry is not validated: an unsupported file format, partition spec, or deletion
    /// vector on it must not fail the read.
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
        entry.deletion_vector = Some(test_dv_info());
        entry.tracking.modified_snapshot_id = Some(1);
        entry.column_files = Some(vec![test_column_file()]);
        let entry = with_field(&entry.into(), &[FILE_FORMAT], Scalar::from("orc"));
        let selection = convert_struct(entry).unwrap().selection_vector().to_vec();
        assert_eq!(selection, [false]);
    }

    #[rstest]
    #[case::content_type(&[CONTENT_TYPE], "Invalid AMT content type value: 5")]
    #[case::tracking_status(&[TRACKING, TRACKING_STATUS], "Invalid AMT tracking status value: 5")]
    fn unknown_enum_value_errors(#[case] path: &[&str], #[case] message: &str) {
        let entry: StructData = added_data_entry("f.parquet", 1, 1, 0, 0).into();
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
        assert_eq!(convert_struct(entry).unwrap().selection_vector(), &[true]);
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
        assert_result_error_with_message(convert_struct(entry), message);
    }

    #[rstest]
    #[case::added_modified_snapshot_id(
        TrackingStatus::Added,
        false,
        false,
        true,
        MODIFIED_SNAPSHOT_ID
    )]
    #[case::modified_column_files(TrackingStatus::Modified, false, true, true, COLUMN_FILES)]
    #[case::modified_dv_and_column_files(TrackingStatus::Modified, true, true, true, COLUMN_FILES)]
    fn live_entry_with_modification_errors(
        #[case] status: TrackingStatus,
        #[case] set_deletion_vector: bool,
        #[case] set_column_files: bool,
        #[case] set_modified_snapshot_id: bool,
        #[case] field: &str,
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
        let result = convert(&[entry]);
        assert_result_error_with_message(result, &format!("has non-null '{field}'"));
    }

    // The conversion's error cases are covered in `dv_conversion`; this checks one propagates.
    #[test]
    fn live_entry_with_unrepresentable_deletion_vector_errors() {
        let mut entry = added_data_entry("f.parquet", 10, 5, 0, 1);
        entry.deletion_vector = Some(DeletionVectorInfo {
            size_in_bytes: 7,
            ..test_dv_info()
        });
        assert_result_error_with_message(convert(&[entry]), "not a valid Iceberg blob size");
    }

    #[rstest]
    fn out_of_range_deletion_vector_errors_even_when_dropped(
        #[values(TrackingStatus::Added, TrackingStatus::Deleted)] status: TrackingStatus,
    ) {
        let mut entry = added_data_entry("data.parquet", 10, 5, 0, 1);
        entry.tracking.status = status;
        entry.deletion_vector = Some(DeletionVectorInfo {
            offset: i64::from(i32::MAX) + 1,
            ..test_dv_info()
        });
        let live = added_data_entry("live.parquet", 10, 5, 5, 1);
        assert_result_error_with_message(
            convert(&[entry, live]),
            "deletion vector offset and size must fit in an i32): Invalid expression evaluation: \
             Strict cast of Int64 to integer failed: Cast error: Can't cast value 2147483648",
        );
    }

    #[test]
    fn empty_input_yields_empty_batch() {
        let engine = SyncEngine::new();
        let out = filtered_to_batch(
            convert_root_entries_to_add_actions(
                &engine,
                entry_batch(&engine, &[]).as_ref(),
                &read_ctx(),
            )
            .unwrap(),
        );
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
        let mut ctx =
            LeafReadContext::new(&engine, &valid_parent(), None, &LEAF_ENTRIES, &read_ctx())
                .unwrap();
        let out = filtered_to_batch(
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &entries).as_ref())
                .unwrap(),
        );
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
        let mut ctx =
            LeafReadContext::new(&engine, &valid_parent(), None, &LEAF_ENTRIES, &read_ctx())
                .unwrap();
        let out = filtered_to_batch(
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &entries).as_ref())
                .unwrap(),
        );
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
        let mut ctx =
            LeafReadContext::new(&engine, &valid_parent(), None, &LEAF_ENTRIES, &read_ctx())
                .unwrap();
        let out = filtered_to_batch(
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &entries).as_ref())
                .unwrap(),
        );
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
        let dv = removed.then(|| MumblingBitmap::deserialize(mumbling_bitmap(&[0])).unwrap());
        let mut ctx =
            LeafReadContext::new(&engine, &valid_parent(), dv, &LEAF_ENTRIES, &read_ctx()).unwrap();
        let out = filtered_to_batch(
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &entries).as_ref())
                .unwrap(),
        );
        let preceding = (!removed).then(|| expected_add_row("p.parquet", 1, 100, 9));
        let expected_rows: Vec<_> = preceding
            .into_iter()
            .chain([expected_add_row("a.parquet", 1, 107, 5)])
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
        let mut ctx =
            LeafReadContext::new(&engine, &valid_parent(), None, &LEAF_ENTRIES, &read_ctx())
                .unwrap();

        let batch1 = [
            leaf_entry("a.parquet", 1, 10, None, None, None),
            leaf_entry("b.parquet", 1, 20, None, None, None),
        ];
        let out1 = filtered_to_batch(
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &batch1).as_ref())
                .unwrap(),
        );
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
        let out2 = filtered_to_batch(
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &batch2).as_ref())
                .unwrap(),
        );
        let expected2 = expected_batch(&engine, &[expected_add_row("c.parquet", 1, 130, 5)]);
        assert_eq!(
            out2.try_into_record_batch().unwrap(),
            expected2.try_into_record_batch().unwrap()
        );
    }

    #[rstest]
    #[case::no_dv(None, 0, 4, &[])]
    #[case::first_batch(Some(&[1, 3, 6][..]), 0, 4, &[false, true, false, true])]
    #[case::offset_batch(Some(&[1, 3, 6][..]), 3, 4, &[true, false, false, true])]
    #[case::batch_past_dv(Some(&[1, 3, 6][..]), 7, 2, &[false, false])]
    #[case::crosses_container(Some(&[255, 256][..]), 254, 3, &[false, true, true])]
    #[case::start_past_u32(Some(&[1][..]), usize::MAX - 1, 1, &[])]
    fn removed_mask_marks_dv_positions_within_batch(
        #[case] positions: Option<&[u32]>,
        #[case] start: usize,
        #[case] len: usize,
        #[case] expected: &[bool],
    ) {
        let dv = positions.map(|p| MumblingBitmap::deserialize(mumbling_bitmap(p)).unwrap());
        assert_eq!(removed_mask(dv.as_ref(), start, len), expected);
    }

    #[test]
    fn manifest_dv_positions_continue_across_uneven_batches() {
        let engine = SyncEngine::new();
        let dv = MumblingBitmap::deserialize(mumbling_bitmap(&[1, 3])).unwrap();
        let mut ctx = LeafReadContext::new(
            &engine,
            &valid_parent(),
            Some(dv),
            &LEAF_ENTRIES,
            &read_ctx(),
        )
        .unwrap();
        let mut convert = |entries: &[ContentTreeNodeEntry]| {
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, entries).as_ref())
                .map(|out| filtered_to_batch(out).try_into_record_batch().unwrap())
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
        let mut ctx =
            LeafReadContext::new(&engine, &valid_parent(), None, &LEAF_ENTRIES, &read_ctx())
                .unwrap();
        let result =
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &[entry]).as_ref());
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
        let dv = removed.then(|| MumblingBitmap::deserialize(mumbling_bitmap(&[0])).unwrap());
        let mut ctx =
            LeafReadContext::new(&engine, &valid_parent(), dv, &LEAF_ENTRIES, &read_ctx()).unwrap();
        let result =
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &[entry]).as_ref());
        if status.is_live() {
            assert_result_error_with_message(result, expected_message);
        } else {
            assert_eq!(filtered_to_batch(result.unwrap()).len(), 0);
        }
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
        let result = LeafReadContext::new(&engine, &parent, None, &LEAF_ENTRIES, &read_ctx());
        assert_result_error_with_message(result, expected_field);
    }

    #[rstest]
    #[case::data_manifest(DataContentType::DataManifest)]
    #[case::delete_manifest(DataContentType::DeleteManifest)]
    fn leaf_non_data_entry_errors(#[case] content_type: DataContentType) {
        let engine = SyncEngine::new();
        let mut entry = leaf_entry("f.parquet", 10, 5, None, None, None);
        entry.content_type = content_type;
        let mut ctx =
            LeafReadContext::new(&engine, &valid_parent(), None, &LEAF_ENTRIES, &read_ctx())
                .unwrap();
        let result =
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &[entry]).as_ref());
        assert_result_error_with_message(result, &format!("content type {content_type:?}"));
    }

    #[test]
    fn leaf_empty_batch_yields_empty_and_preserves_next_row_id() {
        let engine = SyncEngine::new();
        let mut ctx =
            LeafReadContext::new(&engine, &valid_parent(), None, &LEAF_ENTRIES, &read_ctx())
                .unwrap();
        let empty = filtered_to_batch(
            ctx.convert_leaf_entries_to_add_actions(entry_batch(&engine, &[]).as_ref())
                .unwrap(),
        );
        assert_eq!(empty.len(), 0);

        // The empty batch consumes no row IDs, so the next entry still starts at 100.
        let out = filtered_to_batch(
            ctx.convert_leaf_entries_to_add_actions(
                entry_batch(&engine, &[leaf_entry("a.parquet", 1, 10, None, None, None)]).as_ref(),
            )
            .unwrap(),
        );
        let expected = expected_batch(&engine, &[expected_add_row("a.parquet", 1, 100, 5)]);
        assert_eq!(
            out.try_into_record_batch().unwrap(),
            expected.try_into_record_batch().unwrap()
        );
    }

    /// Materializes a [`FilteredEngineData`] by applying its selection vector, so tests can compare
    /// against the surviving `Add` rows.
    fn filtered_to_batch(filtered: FilteredEngineData) -> Box<dyn EngineData> {
        filtered.apply_selection_vector().unwrap()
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
        let root_schema = ManifestReadSchema::new(Some(content_stats)).root;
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

    /// Writes a root of three `DataManifest` entries whose `phys_id` stats are `[200, 300]`,
    /// `[1, 9]`, and `[200, 300]`. The first is deleted and references a leaf that does not exist,
    /// so a leaf filter indexed by live entry rather than by row would misplace every later
    /// decision. The second references `low`, which the test never writes; the third references a
    /// leaf holding `high.parquet` (10 rows, `first_row_id` 1000). With `clustering` set, the root
    /// also stores it as each entry's `clusteringProvider` value.
    fn write_root_of_ranged_leaves(
        engine: &dyn Engine,
        low: ContentTreeNodeEntry,
        clustering: Option<&str>,
    ) -> CheckpointAction {
        let high = write_leaf(
            engine,
            "metadata/high.parquet",
            &[leaf_entry("high.parquet", 100, 10, None, None, None)],
            5,
            1000,
        );
        let deleted = data_manifest_entry("metadata/deleted.parquet", 1, TrackingStatus::Deleted);
        let (stats_type, stats) = match clustering {
            Some(value) => (
                content_stats_with_clustering(),
                [[200, 300, 10, 0], [1, 9, 10, 0], [200, 300, 10, 0]]
                    .map(|x| with_clustering_stats(x_stats(&x_full_stats(), &x), value.into()))
                    .into(),
            ),
            None => (
                x_full_stats(),
                [[200, 300, 10, 0], [1, 9, 10, 0], [200, 300, 10, 0]]
                    .map(|x| x_stats(&x_full_stats(), &x))
                    .into(),
            ),
        };
        let location = table_root().join(ROOT_PATH).unwrap();
        let entries = [deleted, low, high];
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
            let batch = filtered_to_batch(batch?).try_into_record_batch()?;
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
    /// exist, so reading it fails. The leaf that is read keeps its row IDs, whether the root is
    /// read in one batch or one row at a time. A mapped file metadata field stored in the root's
    /// `content_stats` does not change which leaves are skipped.
    #[rstest]
    #[case::unmapped(no_file_metadata, None)]
    #[case::mapped(clustering_mapping, Some(LIQUID))]
    fn read_add_actions_from_amt_never_reads_skipped_leaves(
        #[values(ReadShape::AsIs, ReadShape::Split)] shape: ReadShape,
        #[case] file_metadata: fn() -> FileMetadataRead,
        #[case] clustering: Option<&str>,
    ) {
        let engine = shaped_engine(shape);
        let checkpoint = write_root_of_ranged_leaves(&engine, missing_leaf(), clustering);

        let skipped = read_tree_skipping_with(
            &engine,
            &checkpoint,
            Pred::gt(col!("phys_id"), lit(100i64)),
            file_metadata(),
        );
        assert_eq!(skipped.unwrap(), vec![("high.parquet".to_string(), 1000)]);

        let read = read_tree_skipping_with(
            &engine,
            &checkpoint,
            Pred::lt(col!("phys_id"), lit(100i64)),
            file_metadata(),
        );
        assert_result_error_with_message(read, "metadata/missing.parquet");
    }

    #[rstest]
    fn skipped_and_unordered_leaves_preserve_stats_and_row_ids(
        #[values(ReadShape::Reverse, ReadShape::Interleave)] shape: ReadShape,
    ) {
        // GIVEN: one missing leaf ruled out by the predicate and two leaves with distinct stats
        // and row ID ranges. Each selected leaf contains two batches after reshaping.
        let engine = shaped_engine(shape);
        let make_leaf = |path: &str, names: [&str; 2], base_row_id: i64, min: i64| {
            let entries = names.map(|name| leaf_entry(name, 1, 10, None, None, None));
            let stats =
                [min, min + 10].map(|lower| x_stats(&x_full_stats(), &[lower, lower + 9, 10, 0]));
            let file = write_manifest_with_stats(
                &engine,
                table_root().join(path).unwrap(),
                &entries,
                &x_full_stats(),
                stats.into(),
            );
            let mut leaf = data_manifest_entry(path, file.size as i64, TrackingStatus::Added);
            leaf.tracking = parent_tracking(Some(1), Some(5), Some(5), Some(base_row_id));
            leaf
        };
        let a = make_leaf(
            "metadata/a.parquet",
            ["a0.parquet", "a1.parquet"],
            1000,
            200,
        );
        let b = make_leaf(
            "metadata/b.parquet",
            ["b0.parquet", "b1.parquet"],
            9000,
            300,
        );
        let stats = [[1, 9, 10, 0], [200, 219, 20, 0], [300, 319, 20, 0]]
            .map(|values| x_stats(&x_full_stats(), &values));
        let root = write_manifest_with_stats(
            &engine,
            table_root().join(ROOT_PATH).unwrap(),
            &[missing_leaf(), a, b],
            &x_full_stats(),
            stats.into(),
        );
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap();
        let schema = phys_id_stats_schema();
        let request = skipping_request(&schema, Pred::gt(col!("phys_id"), lit(100i64)), "phys_id");
        let ctx = ReadContext {
            stats: Some(StatsRead::try_new(&checkpoint, &request).unwrap()),
            ..read_ctx()
        };

        // WHEN: the selected leaves arrive in reverse order or interleaved.
        let batches = read_tree_with(&engine, &checkpoint, &ctx).unwrap();

        // THEN: each data file keeps its own stats and inherits the correct leaf-local row ID.
        let mut rows = Vec::new();
        for batch in batches {
            let add = batch.column_by_name(ADD_NAME).unwrap().as_struct();
            let paths = add.column_by_name(PATH_NAME).unwrap().as_string::<i32>();
            let ids = add
                .column_by_name(BASE_ROW_ID_NAME)
                .unwrap()
                .as_primitive::<Int64Type>();
            let stats = add.column_by_name(STATS_PARSED).unwrap().as_struct();
            let counts = stats
                .column_by_name(NUM_RECORDS)
                .unwrap()
                .as_primitive::<Int64Type>();
            let min = stats.column_by_name(MIN_VALUES).unwrap().as_struct();
            let min = min
                .column_by_name("phys_id")
                .unwrap()
                .as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                rows.push((
                    paths.value(row).to_owned(),
                    ids.value(row),
                    counts.value(row),
                    min.value(row),
                ));
            }
        }
        rows.sort();
        assert_eq!(
            rows,
            [
                ("a0.parquet".into(), 1000, 10, 200),
                ("a1.parquet".into(), 1010, 10, 210),
                ("b0.parquet".into(), 9000, 10, 300),
                ("b1.parquet".into(), 9010, 10, 310),
            ]
        );
    }

    #[rstest]
    fn read_add_actions_from_amt_rejects_unreadable_leaf_only_when_not_skipped(
        #[values(ReadShape::AsIs, ReadShape::Split)] shape: ReadShape,
    ) {
        let engine = shaped_engine(shape);
        let mut unreadable = missing_leaf();
        unreadable.manifest_info.as_mut().unwrap().format_version = 0;
        let checkpoint = write_root_of_ranged_leaves(&engine, unreadable, None);

        let skipped =
            read_tree_skipping(&engine, &checkpoint, Pred::gt(col!("phys_id"), lit(100i64)));
        assert_eq!(skipped.unwrap(), vec![("high.parquet".to_string(), 1000)]);

        assert_result_error_with_message(
            read_tree_skipping(&engine, &checkpoint, Pred::lt(col!("phys_id"), lit(100i64))),
            "only supports format version",
        );
    }
}
