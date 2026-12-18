//! Plan node operator kinds and their payloads.
//!
//! [`Operator`] enumerates every operator. Each operator's payload struct is defined
//! below.

use std::collections::HashMap;
use std::num::NonZero;
use std::sync::{Arc, LazyLock};

use derive_more::From;
use strum::Display;
use url::Url;

use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::expressions::{ColumnName, ExpressionRef, PredicateRef, Scalar, StructData};
use crate::file_uri::resolve_file_uri;
use crate::plans::FileNamer;
use crate::schema::{
    ArrayType, DataType, PrimitiveType, SchemaRef, StructField, StructType, ToSchema,
    lazy_schema_ref, schema_ref,
};
use crate::table_properties::ParquetCompressionCodec;
pub use crate::table_properties::ParquetDataPageFormat;
use crate::uri_reference::scheme_len;
use crate::utils::CollectInto;
use crate::{FileMeta, KernelError, KernelResult};

// ============================================================================
// Operator: enumerates every operator kind
// ============================================================================

/// Plan node operators, grouped below by input arity. Each variant wraps a payload struct
/// documenting that operator's semantics, invariants, and output shape.
///
/// An operator that reshapes its rows (a source, projection, aggregation, inner join, or file
/// scan) carries a `schema` field holding its output schema. File writes emit
/// [`FILE_META_SCHEMA`], followed by any configured statistics; see [`WriteParquet`].
/// The remaining operators inherit an input's schema; each payload's docs name which input.
#[derive(Debug, Clone, Display, From)]
#[strum(serialize_all = "snake_case")]
pub enum Operator {
    // === Source operators (0 inputs) =========================================
    // TODO(#3517): Unify JSON and Parquet scan/write nodes.
    ScanParquet(ScanParquet),
    ScanJson(ScanJson),
    ListFiles(ListFiles),
    Values(Values),
    /// Reads all rows of a relation previously retained by the engine. The [`RelationRef`]'s
    /// schema is this node's output schema.
    RelationSource(RelationRef),

    // === Unary operators (1 input) ===========================================
    Project(Project),
    Filter(Filter),
    DynamicScan(DynamicScan),
    Aggregate(Aggregate),
    PrefixSum(PrefixSum),

    // === Binary operators (2 inputs) =========================================
    SemiJoin(SemiJoin),
    InnerJoin(InnerJoin),

    // === N-ary operators (variable inputs) ===================================
    UnionAll(UnionAll),
    WriteJson(WriteJson),
    WriteParquet(WriteParquet),
    WriteMultiFileParquet(WriteMultiFileParquet),
}

/// File metadata returned by write nodes: the fully qualified `location`, `size` in bytes,
/// and `last_modified` in milliseconds since the Unix epoch.
pub static FILE_META_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "location": STRING,
    not_null "size": LONG,
    not_null "last_modified": LONG,
};

/// Output schema of [`ListFiles`]: plain decoded `absolute_path` and `relative_path` strings, size
/// in bytes, `is_dir`, and `last_modified` in milliseconds since the Unix epoch.
pub static LIST_FILES_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "absolute_path": STRING,
    not_null "relative_path": STRING,
    not_null "size": LONG,
    not_null "is_dir": BOOLEAN,
    not_null "last_modified": LONG,
};

/// Recursively lists files and directory entries beneath a hierarchical table-root URL.
///
/// # Implementation Contract
///
/// - `relative_path` MUST be a plain decoded path relative to `base_url`. `absolute_path` MUST
///   append it to the decoded base, preserving `scheme:[//authority]` verbatim.
/// - `is_dir` MUST identify directory rows, whose paths MUST end in `/`.
/// - `last_modified` MUST be the backend mtime, or `i64::MAX` when unavailable.
/// - Empty directories MUST be included when reported by the backend. Ordering is unspecified.
/// - Implementations MUST NOT apply Delta-specific filtering; filtering and URI encoding are
///   caller-owned.
#[derive(Debug, Clone)]
pub struct ListFiles {
    /// Hierarchical directory URL ending in `/`.
    pub base_url: Url,
    /// Declared output schema; builders use [`LIST_FILES_SCHEMA`].
    pub schema: SchemaRef,
}

impl ListFiles {
    /// The declared schema for this operator's output.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }
}

/// Writes all rows from one or more input relations to a single newline-delimited JSON file at
/// `file_path`.
/// Outputs exactly one row after the write succeeds: [`FILE_META_SCHEMA`] followed by the named
/// `stats_agg` results in list order (see [`StatsAgg`]).
/// [`PlanBuilder::write_json`](crate::PlanBuilder::write_json) validates input schemas and resolves
/// the write and output schemas.
///
/// # Implementation Contract
///
/// - `write_schema` supplies the JSON field names and types. Every input batch must match its field
///   order, types and nullability. A schema mismatch is an error and must leave the destination
///   untouched.
/// - When `overwrite` is false, the destination must be created atomically without replacing an
///   existing or otherwise return a FileAlreadyExists error. When true, existing files may be
///   replaced.
/// - When `ordered` is true, all rows from input N must be written before any rows from input N+1,
///   following the order of [`PlanNode::inputs`](super::plan::PlanNode::inputs). Row order within
///   each input is unspecified. When false, rows from different inputs may be interleaved. See
///   example below.
/// - No rows across all inputs is considered invalid (Delta metadata files, e.g. commits and
///   checkpoints, should never be empty). It is recommended that implementors reject such inputs
///   with an error, however kernel does not rely on such behavior and will perform its own
///   pre-write validations to ensure this does not happen.
/// - Statistics must be computed before the destination is created or replaced, so that a
///   statistics error leaves the destination untouched. Otherwise a failed write could leave an
///   atomically created file, such as a commit, in place.
/// - Kernel will never emit a plan with distinct write nodes targeting the same destination.
/// - All consumers of a shared write node must reuse its completed result, including after
///   optimization. Consuming that node again must not repeat the write.
///
/// # Ordering Example
///
/// Suppose input 0 contains `{"id":1}` and `{"id":2}`, and input 1 contains `{"id":3}`.
/// With `ordered = true`, the file may contain:
///
/// ```text
/// {"id":1}
/// {"id":2}
/// {"id":3}
/// ```
///
/// The first two lines may be swapped, but `{"id":3}` must follow both.
///
/// # Errors
///
/// - [`KernelError::Schema`] if the write schema is unsupported or an input batch does not match
///   it.
/// - [`KernelError::FileAlreadyExists`] if the destination exists and `overwrite` is false.
#[derive(Debug, Clone)]
pub struct WriteJson {
    /// [`FILE_META_SCHEMA`] followed by the `stats_agg` output fields, resolved by
    /// [`PlanBuilder::write_json`](crate::PlanBuilder::write_json).
    pub output_schema: SchemaRef,
    /// Named aggregate statistics over all input rows, in output-column order.
    pub stats_agg: Vec<StatsAgg>,
    /// Schema of the first supplied input, even when that input is absent, resolved by
    /// [`PlanBuilder::write_json`](crate::PlanBuilder::write_json). All inputs must match its
    /// field names, order, types, and nullability at every nesting level. Field metadata may
    /// differ.
    pub write_schema: SchemaRef,
    /// Fully qualified URL of the destination file.
    pub file_path: Url,
    /// Whether an existing destination may be replaced.
    pub overwrite: bool,
    /// Whether inputs must be written in their declared order; ordering within an input is
    /// unspecified. For example, Delta uses this to write the `commitInfo` action before other
    /// actions in a commit.
    pub ordered: bool,
}

impl WriteJson {
    /// Configures a single-file write with no statistics, overwrite, or input ordering. The write
    /// and output schemas are resolved from the inputs by
    /// [`PlanBuilder::write_json`](crate::PlanBuilder::write_json).
    pub fn new(file_path: Url) -> Self {
        Self {
            output_schema: FILE_META_SCHEMA.clone(),
            stats_agg: Vec::new(),
            write_schema: schema_ref! {},
            file_path,
            overwrite: false,
            ordered: false,
        }
    }

    /// Sets the aggregate statistics returned after the file metadata.
    pub fn with_stats_agg(mut self, stats_agg: impl CollectInto<Vec<StatsAgg>>) -> Self {
        self.stats_agg = stats_agg.collect_into();
        self
    }

    /// Sets whether an existing destination may be replaced.
    pub fn with_overwrite(mut self, overwrite: bool) -> Self {
        self.overwrite = overwrite;
        self
    }

    /// Sets whether inputs must be written in their declared order.
    pub fn with_ordered(mut self, ordered: bool) -> Self {
        self.ordered = ordered;
        self
    }
}

/// Writes all input rows to one Parquet file and returns file metadata and aggregate statistics.
///
/// `write_schema` covers every input column and supplies file metadata, including Parquet field
/// IDs. Field order, names, types (including nested fields), and nullability must match. The
/// engine must use explicit codec and data-page choices. It chooses unspecified options and
/// row-group sizes.
/// The output is [`FILE_META_SCHEMA`] followed by the named `stats_agg` results in list order
/// (see [`StatsAgg`]). Inputs must bind identical statistics schemas, including metadata.
///
/// The atomic-create, overwrite, input ordering, nonempty input, statistics, and
/// duplicate-destination contracts of [`WriteJson`] also apply.
/// [`PlanBuilder::write_parquet`](crate::PlanBuilder::write_parquet) validates input schemas and
/// resolves the output schema. Executors must reject invalid `FILE` values before creating or
/// replacing the destination.
#[derive(Debug, Clone)]
pub struct WriteParquet {
    /// Output schema of the relation containing file descriptors (`location`, `size`,
    /// `last_modified`) and configured aggregate statistics, resolved by
    /// [`PlanBuilder::write_parquet`](crate::PlanBuilder::write_parquet).
    pub output_schema: SchemaRef,
    /// Named aggregate statistics over all input rows, in output-column order.
    pub stats_agg: Vec<StatsAgg>,
    /// Schema of the rows written to Parquet, including Parquet field metadata.
    pub write_schema: SchemaRef,
    /// Fully qualified URL of the destination file.
    pub file_path: Url,
    /// Whether an existing destination may be replaced.
    pub overwrite: bool,
    /// Whether all rows from each input must precede rows from the next input.
    pub ordered: bool,
    /// Compression codec, or `None` to let the engine choose. `Uncompressed` disables compression.
    /// The engine chooses the compression level.
    ///
    /// To apply `delta.parquet.compression.codec`, set this field from
    /// `TableProperties::compression_codec_or_default()`. Executors do not read table properties.
    pub compression_codec: Option<ParquetCompressionCodec>,
    /// Data-page format, or `None` to let the engine choose.
    pub data_page_format: Option<ParquetDataPageFormat>,
}

impl WriteParquet {
    /// Configures a single-file write with no statistics, overwrite, or input ordering.
    /// The engine chooses compression and data-page format unless explicitly set.
    pub fn new(write_schema: SchemaRef, file_path: Url) -> Self {
        Self {
            output_schema: FILE_META_SCHEMA.clone(),
            stats_agg: Vec::new(),
            write_schema,
            file_path,
            overwrite: false,
            ordered: false,
            compression_codec: None,
            data_page_format: None,
        }
    }

    /// Sets the aggregate statistics returned after the file metadata.
    pub fn with_stats_agg(mut self, stats_agg: impl CollectInto<Vec<StatsAgg>>) -> Self {
        self.stats_agg = stats_agg.collect_into();
        self
    }

    /// Sets whether an existing destination may be replaced.
    pub fn with_overwrite(mut self, overwrite: bool) -> Self {
        self.overwrite = overwrite;
        self
    }

    /// Sets whether inputs must be written in their declared order.
    pub fn with_ordered(mut self, ordered: bool) -> Self {
        self.ordered = ordered;
        self
    }

    /// Sets the compression codec.
    pub fn with_compression_codec(mut self, codec: ParquetCompressionCodec) -> Self {
        self.compression_codec = Some(codec);
        self
    }

    /// Sets the format of data pages.
    pub fn with_data_page_format(mut self, format: ParquetDataPageFormat) -> Self {
        self.data_page_format = Some(format);
        self
    }
}

/// A named aggregate statistic produced by [`WriteJson`], [`WriteParquet`] or
/// [`WriteMultiFileParquet`].
///
/// A write returns its statistics after the file metadata, one column per statistic in list order.
/// Single-file writes compute each statistic over all rows of every write input;
/// [`WriteMultiFileParquet`] computes it over the rows of one output file group. Statistics use
/// the usual [`Agg`] null semantics. Every present input must resolve the statistic to the same
/// output field, including metadata.
#[derive(Debug, Clone)]
pub struct StatsAgg {
    /// Output column name.
    pub name: String,
    /// Aggregate over the rows in each output file.
    pub agg: Agg,
}

impl StatsAgg {
    /// Names an aggregate statistic.
    pub fn new(name: impl Into<String>, agg: Agg) -> Self {
        Self {
            name: name.into(),
            agg,
        }
    }
}

/// Configures one write that can create multiple Parquet files beneath [`Self::base_url`].
///
/// The executor returns one row per completed file. Each row starts with the columns in
/// [`FILE_META_SCHEMA`], followed by one column per entry in [`Self::stats_agg`], in list order.
/// Each statistic covers only the rows written to that file.
/// If the inputs yield no rows, the executor creates no files and returns no rows.
///
/// # Implementation Contract
///
/// - Each input batch must match `write_schema`, with the same input-matching rules as
///   [`WriteParquet`]. A mismatch fails the write. Files completed before that batch may remain.
/// - Each file contains at least one row and is created atomically without overwriting an existing
///   object. Executors choose how to group rows using the soft row target. Output is not ordered.
/// - A shared write node must execute only once per plan execution, including after optimization.
///   All consumers receive the metadata and statistics for the same written files.
/// - Invalid `FILE` values and a file's statistics must be evaluated before that file is written.
///   Executors may evaluate every file before writing any.
/// - Execution failures, including naming and storage errors, may leave completed files. Incomplete
///   files must not be visible.
///
/// # Example
///
/// One valid execution with [`FileNamer::UuidParquet`] (`prefix: None`), a two-row target, and
/// `COUNT(*) AS count, MIN(id) AS min_id` is:
///
/// ```text
/// base_url: s3://out/
///
/// Input relation (batch marks the input batch boundaries):
/// batch | id
/// ------+---
/// 1     | 1
/// 1     | 2
/// 2     | 3
/// 2     | 4
///
/// Written files (<uuid-1> and <uuid-2> stand for generated UUIDs):
/// location                  | id rows
/// ---------------------------+--------
/// s3://out/<uuid-1>.parquet | [1, 2]
/// s3://out/<uuid-2>.parquet | [3, 4]
///
/// Output relation (FILE_META_SCHEMA followed by named statistics):
/// location                  | size      | last_modified | count | min_id
/// --------------------------+-----------+---------------+-------+-------
/// s3://out/<uuid-1>.parquet | <bytes-1> | <time-1>      | 2     | 1
/// s3://out/<uuid-2>.parquet | <bytes-2> | <time-2>      | 2     | 3
/// ```
#[derive(Debug, Clone)]
pub struct WriteMultiFileParquet {
    /// File descriptors followed by statistics. The final schema is resolved against the inputs by
    /// [`PlanBuilder::write_multi_file_parquet`](crate::PlanBuilder::write_multi_file_parquet).
    pub output_schema: SchemaRef,
    /// Named aggregate statistics over each file's rows, in output-column order.
    pub stats_agg: Vec<StatsAgg>,
    /// Schema of the rows written to each Parquet file, including Parquet field IDs.
    pub write_schema: SchemaRef,
    /// Hierarchical directory URL ending in `/`, without a query or fragment.
    pub base_url: Url,
    /// Configures a fresh relative path for each emitted file; `base_url` owns the directory.
    pub file_namer: FileNamer,
    /// Soft row-count target; files may exceed it at batch boundaries. `None` sets no row target.
    pub target_rows_per_file: Option<NonZero<u64>>,
    /// Compression codec, with the same semantics as [`WriteParquet::compression_codec`].
    pub compression_codec: Option<ParquetCompressionCodec>,
    /// Data-page format, with the same semantics as [`WriteParquet::data_page_format`].
    pub data_page_format: Option<ParquetDataPageFormat>,
}

impl WriteMultiFileParquet {
    /// Creates a write configuration with the supplied naming strategy and per-file statistics.
    /// The base URL must be hierarchical, end in `/`, and have no query or fragment.
    /// Compression and data-page format default to engine policy.
    pub fn try_new(
        write_schema: SchemaRef,
        base_url: Url,
        file_namer: FileNamer,
        stats_agg: impl CollectInto<Vec<StatsAgg>>,
    ) -> crate::Result<Self> {
        validate_base_url(&base_url)?;
        let stats_agg = stats_agg.collect_into();
        let output_schema = derive_write_output_schema(
            &write_schema,
            std::iter::empty(),
            &stats_agg,
            &FILE_META_SCHEMA,
        )?;
        Ok(Self {
            output_schema,
            stats_agg,
            write_schema,
            base_url,
            file_namer,
            target_rows_per_file: None,
            compression_codec: None,
            data_page_format: None,
        })
    }

    /// Generates a fresh validated output file URL beneath [`Self::base_url`].
    ///
    /// The generated name must be a nonempty relative path without a scheme, query, or fragment,
    /// resolving beneath `base_url`.
    pub fn generate_file_url(&self) -> KernelResult<Url> {
        let file_name = self.file_namer.next_path()?;
        let invalid = |cause: &str| {
            KernelError::unsupported_file_uri(format!(
                "WriteMultiFileParquet requires a nonempty relative file path beneath its base \
                 URL {}, without a query or fragment; generated name {file_name} is invalid: \
                 {cause}",
                self.base_url
            ))
        };
        if scheme_len(&file_name).is_some() || file_name.contains(['?', '#']) {
            return Err(invalid("name must not have a scheme, query, or fragment"));
        }
        resolve_file_uri(&self.base_url, &file_name).map_err(|err| invalid(&err.to_string()))
    }

    /// Sets the soft row-count target for each file.
    pub fn with_target_rows_per_file(mut self, target_rows_per_file: NonZero<u64>) -> Self {
        self.target_rows_per_file = Some(target_rows_per_file);
        self
    }

    /// Sets the compression codec, leaving compression levels to the engine.
    pub fn with_compression_codec(mut self, codec: ParquetCompressionCodec) -> Self {
        self.compression_codec = Some(codec);
        self
    }

    /// Sets the format of data pages.
    pub fn with_data_page_format(mut self, format: ParquetDataPageFormat) -> Self {
        self.data_page_format = Some(format);
        self
    }
}

/// An engine-assigned identifier for a relation retained by a
/// [`PlanExecutor`](crate::plans::PlanExecutor). Opaque to kernel.
pub type RelationId = String;

/// An opaque handle to a relation retained by the engine's
/// [`PlanExecutor`](crate::plans::PlanExecutor). See [`Operator::RelationSource`].
///
/// Kernel holds only the [`RelationId`] and the output schema. The connector is responsible for
/// ensuring that a retained relation stays valid for as long as a consuming API may need it.
/// If a plan reads a handle that the executor cannot resolve to the original retained relation,
/// the executor should return an error. See
/// [`PlanExecutor::execute_and_retain`](crate::plans::PlanExecutor::execute_and_retain).
#[derive(Debug, Clone)]
pub struct RelationRef {
    id: RelationId,
    schema: SchemaRef,
}

impl RelationRef {
    /// A handle to the relation identified by `id`, producing rows matching `schema`.
    pub fn new(id: impl Into<RelationId>, schema: impl Into<SchemaRef>) -> Self {
        Self {
            id: id.into(),
            schema: schema.into(),
        }
    }

    /// The engine-assigned identifier of the retained relation.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The output schema of the retained relation.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }
}

/// One file to scan plus literal values broadcast to every row read from that file.
///
/// `file_constants` holds one [`Scalar`] per entry in the parent scan node's
/// [`ScanParquet::file_constant_columns`] / [`ScanJson::file_constant_columns`], in the
/// same order.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanFile {
    pub meta: FileMeta,
    /// One [`Scalar`] per `file_constant_columns` on the enclosing scan node, same order.
    pub file_constants: Vec<Scalar>,
}

impl ScanFile {
    /// A scan file with no file-constant column values.
    pub fn new(meta: FileMeta) -> Self {
        Self {
            meta,
            file_constants: Vec::new(),
        }
    }
}

impl From<FileMeta> for ScanFile {
    fn from(meta: FileMeta) -> Self {
        Self::new(meta)
    }
}

/// Reads Parquet `files` into row batches matching `schema`. The engine returns exactly the
/// columns named by `schema`, in schema order.
///
/// Output row order is unspecified: the engine is free to read `files` in any order, in
/// parallel, and to interleave rows from different files.
///
/// # Column resolution
///
/// The engine iterates `schema`'s fields in order; for each field it produces one column of
/// output:
///
/// 1. **Metadata columns**: if the field is annotated as a metadata column (e.g. via
///    [`StructField::create_metadata_column`] with [`MetadataColumnSpec::RowIndex`]), the engine
///    populates it from the read context rather than from the Parquet file. See [Metadata columns]
///    below.
/// 2. **File-constant columns**: if the field's name appears in [`Self::file_constant_columns`],
///    the engine broadcasts the corresponding entry from [`ScanFile::file_constants`] for the file
///    being read (not from Parquet bytes). See [File-constant columns] below.
/// 3. **Data columns**: otherwise the engine attempts to locate the field in the Parquet file, in
///    this order:
///    - **Field ID**: if the field carries a Parquet field ID via
///      [`ColumnMetadataKey::ParquetFieldId`] metadata, match it against the Parquet column with
///      the same field id.
///    - **Field name**: otherwise, or if no Parquet column has the requested field id, match by
///      column name.
///    - **No match**: the output column is filled with NULLs when the field is nullable. When the
///      field is non-nullable, the executor should make a best effort to return an error; see
///      [Nullability].
///
/// Parquet columns not referenced by any `schema` field are ignored.
///
/// [Nullability]: crate::plans#nullability
/// [Metadata columns]: #metadata-columns
/// [File-constant columns]: #file-constant-columns
/// [`StructField::create_metadata_column`]: crate::schema::StructField::create_metadata_column
/// [`MetadataColumnSpec::RowIndex`]: crate::schema::MetadataColumnSpec::RowIndex
/// [`ColumnMetadataKey::ParquetFieldId`]: crate::schema::ColumnMetadataKey::ParquetFieldId
///
/// ## Example
///
/// Consider a `schema` with the following fields (none of which are metadata columns):
/// - Column 0: `"i_logical"` (integer, non-null) with field ID 1 (via
///   [`ColumnMetadataKey::ParquetFieldId`])
/// - Column 1: `"s"` (string, nullable) with no field ID metadata
/// - Column 2: `"i2"` (integer, nullable) with no field ID metadata
///
/// And a Parquet file containing these columns:
/// - Column 0: `"i2"` (integer, nullable) with field ID 3
/// - Column 1: `"i"` (integer, non-null) with field ID 1
/// - No `"s"` column present
///
/// Resolving each `schema` field in turn:
/// - `"i_logical"` matches `"i"` by field ID (both have ID 1).
/// - `"s"` has no matching Parquet column, so the output column is filled with NULLs.
/// - `"i2"` matches `"i2"` by column name (no field ID to match on).
///
/// The returned data contains exactly 3 columns in schema order:
/// `{i_logical: parquet[1], s: NULL.., i2: parquet[0]}`.
///
/// # Metadata columns
///
/// A field marked as a row index metadata column (via [`StructField::create_metadata_column`]
/// with [`MetadataColumnSpec::RowIndex`]) is populated by the engine with the 0-based row
/// position within the file (`LONG`, non-nullable); a file with 5 rows yields `[0, 1, 2, 3, 4]`.
/// The column name is caller-chosen (commonly `"row_index"`).
///
/// # File-constant columns
///
/// [`Self::file_constant_columns`] names output fields whose values are identical for every row
/// in a given file (for example Delta partition columns or a table-changes `version`). Types and
/// nullability come from [`Self::schema`]; [`ScanFile::file_constants`] supplies the per-file
/// literals in the same order as `file_constant_columns`.
///
/// File-constant columns are distinct from [metadata columns], which are engine-generated
/// (such as row index). [`DynamicScan::file_constant_columns`] is the same concept for the
/// [`DynamicScan`] node.
///
/// # Invariants
///
/// - `files[i].file_constants.len() == file_constant_columns.len()` for every `i`.
/// - Every name in `file_constant_columns` resolves to a field in `schema` that is not a metadata
///   column.
/// - Each scalar in `file_constants` is compatible with its schema field's type.
#[derive(Debug, Clone)]
pub struct ScanParquet {
    pub files: Vec<ScanFile>,
    pub file_constant_columns: Vec<String>,
    pub schema: SchemaRef,
}

/// Reads newline-delimited JSON `files` (one JSON object per line) into row batches matching
/// `schema`.
///
/// Column resolution matches [`ScanParquet`]: metadata columns, then file-constant columns
/// (see [`Self::file_constant_columns`] and [`ScanFile::file_constants`]), then fields read from
/// each JSON line. Missing JSON fields produce NULL for nullable `schema` fields. For a missing or
/// NULL non-nullable field, the executor should make a best effort to return an error; see
/// [Nullability].
///
/// [Nullability]: crate::plans#nullability
///
/// Output row order is unspecified: the engine is free to read `files` in any order, in
/// parallel, and to interleave rows from different files.
///
/// # File-constant columns
///
/// Same contract as [`ScanParquet::file_constant_columns`].
///
/// # Invariants
///
/// Same invariants as [`ScanParquet`].
#[derive(Debug, Clone)]
pub struct ScanJson {
    pub files: Vec<ScanFile>,
    pub file_constant_columns: Vec<String>,
    pub schema: SchemaRef,
}

/// Inline literal rows. Each `rows[i]` carries one [`Scalar`] per **top-level** field
/// of `schema`, in field order; `rows[i].len() == schema.fields().count()` for every
/// row. Nested struct values are encoded as [`Scalar::Struct`], and array / map
/// values as [`Scalar::Array`] / [`Scalar::Map`]; nested leaves are not flattened
/// into the row vec.
///
/// # Example (flat)
///
/// Two rows over `{ id: int, active: bool }`:
///
/// ```text
/// Values {
///     schema: { id: int, active: bool },
///     rows: [
///         [1, true],
///         [2, false],
///     ],
/// }
/// ```
///
/// produces:
///
/// ```text
/// id | active
/// ---+--------
///  1 |  true
///  2 | false
/// ```
///
/// # Example (nested)
///
/// Two rows over `{ id: int, address: { city: string, zip: int } }`. The `address`
/// field is one top-level slot in the row vec, populated with a single
/// `Scalar::Struct`:
///
/// ```text
/// Values {
///     schema: { id: int, address: { city: string, zip: int } },
///     rows: [
///         [1, Scalar::Struct({ city: "NYC", zip: 10001 })],
///         [2, Scalar::Struct({ city: "SF",  zip: 94102 })],
///     ],
/// }
/// ```
///
/// produces:
///
/// ```text
/// id | address.city | address.zip
/// ---+--------------+------------
///  1 |     NYC      |    10001
///  2 |     SF       |    94102
/// ```
#[derive(Debug, Clone)]
pub struct Values {
    pub schema: SchemaRef,
    pub rows: Vec<Vec<Scalar>>,
}

impl Values {
    /// Literal `rows` matching `schema`. Empty `rows` is the uninhabited relation over `schema`.
    pub fn new(schema: impl Into<SchemaRef>, rows: Vec<Vec<Scalar>>) -> Self {
        Self {
            schema: schema.into(),
            rows,
        }
    }
}

/// Collect rows of `T` into a [`Values`] node.
///
/// Schema comes from [`ToSchema`]. Each row is converted via [`Into<StructData>`] and peeled into
/// top-level field scalars (nested fields remain [`Scalar::Struct`]).
impl<T: Into<StructData> + ToSchema> FromIterator<T> for Values {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let rows = iter.into_iter().map(|row| row.into().into_parts().1);
        Self::new(T::schema_ref().clone(), rows.collect())
    }
}

/// Inverse of [`FromIterator<T> for Values`]: rebuild each row as [`StructData`] and convert via
/// [`TryFrom`].
impl<T> TryFrom<Values> for Vec<T>
where
    T: TryFrom<StructData, Error = KernelError>,
{
    type Error = KernelError;

    fn try_from(Values { schema, rows }: Values) -> KernelResult<Self> {
        let rows = rows
            .into_iter()
            .map(|row| Ok(StructData::from_values_unchecked(Arc::clone(&schema), row)));
        crate::expressions::struct_rows::decode_rows::<T>(rows).collect()
    }
}

/// Projects the input through `expr` into rows of `schema`.
///
/// `expr` must be a struct constructor or struct patch whose fields match `schema`. It is
/// evaluated with `schema` as its output struct type: the struct's fields are the output
/// columns, `schema` supplies names and nullability, and any type or arity mismatch is an error.
/// Downstream nodes see the logical field names declared in `schema`.
///
/// A struct patch carries the input struct through field by field, naming only the columns that
/// change -- replacing or dropping existing fields and injecting new ones -- while everything else
/// passes through unchanged, so it costs O(changes) rather than O(schema width). The patched
/// result still covers every field in `schema`.
///
/// # Example
///
/// Input `{ id, first, last, add: { path, size, stats_parsed: { numRecords } } }` projected to
/// `{ id, names, file_meta }`, showing passthrough, array construction, nested input access, and a
/// struct output column:
///
/// ```text
/// Project {
///     expr: Expression::struct_from([
///         col!("id"),
///         Expression::array([col!("first"), col!("last")]),
///         Expression::struct_from([
///             col!("add.path"),
///             col!("add.size"),
///             col!("add.stats_parsed.numRecords"),
///         ]),
///     ]),
///     schema: {
///         id: int,
///         names: array<string>,
///         file_meta: { path: string, size: long, num_records: long },
///     },
/// }
/// ```
#[derive(Debug, Clone)]
pub struct Project {
    pub expr: ExpressionRef,
    pub schema: SchemaRef,
}

/// Keeps input rows where `predicate` evaluates true (SQL null semantics).
/// Output schema is the input schema unchanged.
#[derive(Debug, Clone)]
pub struct Filter {
    pub predicate: PredicateRef,
}

/// File formats supported by [`DynamicScan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileType {
    Parquet,
    Json,
}

/// Reads data files from an upstream stream of file-metadata tuples, one input row per file.
/// For each row, the path, size, and last-modified columns describe the file; the engine resolves
/// its path against `base_url` (see below), opens it as `file_type`, and reads columns matching
/// `schema`.
///
/// `file_constant_columns` lists upstream columns whose per-file values are broadcast onto
/// every emitted file row. This is file-constant metadata, the same concept as
/// [`ScanParquet::file_constant_columns`]. Each named input field must have the same type and
/// nullability as its output field. See the example below.
///
/// `dv_column`, when set, names a nullable column on the upstream row holding a Delta
/// [`DeletionVectorDescriptor`] struct. The engine resolves it into a roaring bitmap
/// and drops file rows whose row index appears in the DV. A NULL value for a given
/// input row means "no DV for this file", so all file rows are emitted. `None` means the
/// scan has no deletion-vector column at all, so no DV is applied and every file row is emitted.
///
/// [`DeletionVectorDescriptor`]: crate::actions::deletion_vector::DeletionVectorDescriptor
///
/// Each path value is resolved against `base_url` via [`Url::join`]. URL-reference resolution need
/// not stay under `base_url`: a different-scheme absolute URL replaces the base, while a value
/// starting with `/` or `//` replaces its path or authority.
///
/// Output row order is unspecified: the engine is free to read files in any order, in
/// parallel, and to interleave rows from different files. The relative order of upstream
/// rows is not preserved.
///
/// # Example
///
/// Given an upstream metadata stream and a `DynamicScan` configuration:
///
/// ```text
/// upstream (metadata)
///     path             | size | filemod | version | dv
///     -----------------+------+---------+---------+------
///     part-0.parquet   | 1024 |  100000 |       7 | NULL
///     part-1.parquet   | 2048 |  200000 |       8 | NULL
/// ```
/// ```text
/// DynamicScan {
///     schema: { id: int, name: string, version: long },
///     file_type: Parquet,
///     base_url: "s3://table/",
///     file_constant_columns: ["version"],
///     path_column: "path",
///     file_size_column: "size",
///     last_modified_column: "filemod",
///     dv_column: "dv",
/// }
/// ```
/// The engine opens `s3://table/part-0.parquet` and `s3://table/part-1.parquet`, reads
/// `{id, name}` from each, sees a NULL DV for each file so all rows survive, and
/// broadcasts the row's `version` onto every emitted file row. One possible output
/// (row order is not guaranteed):
/// ```text
///     | id | name | version
///     +----+------+--------
///     |  3 |  c   |       8
///     |  2 |  b   |       7
///     |  4 |  d   |       8
///     |  1 |  a   |       7
/// ```
#[derive(Debug, Clone)]
pub struct DynamicScan {
    pub schema: SchemaRef,
    pub file_type: FileType,
    /// Hierarchical base URL ending in `/` against which per-row path values resolve.
    pub base_url: Url,
    pub file_constant_columns: Vec<String>,
    /// Non-nullable input column holding the per-row file path or URL fragment.
    pub path_column: ColumnName,
    /// Non-nullable input column with the file's total size in bytes.
    pub file_size_column: ColumnName,
    /// Non-nullable input column with the last-modified timestamp in milliseconds since epoch.
    pub last_modified_column: ColumnName,
    /// Optional nullable input column with the schema of [`DeletionVectorDescriptor`]; `None`
    /// when the scanned files never carry deletion vectors.
    pub dv_column: Option<ColumnName>,
}

impl DynamicScan {
    /// Constructs a [`DynamicScan`] whose emitted rows match `output_schema`.
    ///
    /// `input_schema` describes the upstream rows containing file metadata. The scan reads
    /// `file_type` files relative to `base_url`.
    ///
    /// # Errors
    ///
    /// Returns an error when `base_url` is not hierarchical or does not end in `/`; when a required
    /// metadata column or a configured deletion-vector column is absent, has an incompatible type,
    /// or has invalid nullability; or when a file-constant column is absent from either schema, is
    /// a metadata column, or has different input and output types or nullability.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        input_schema: &SchemaRef,
        output_schema: impl Into<SchemaRef>,
        file_type: FileType,
        base_url: Url,
        file_constant_columns: impl IntoIterator<Item = impl Into<String>>,
        path_column: ColumnName,
        file_size_column: ColumnName,
        last_modified_column: ColumnName,
        dv_column: Option<ColumnName>,
    ) -> KernelResult<Self> {
        let schema = output_schema.into();
        let file_constant_columns = file_constant_columns
            .into_iter()
            .map(Into::into)
            .collect::<Vec<_>>();
        let dynamic_scan = Self {
            schema,
            file_type,
            base_url,
            file_constant_columns,
            path_column,
            file_size_column,
            last_modified_column,
            dv_column,
        };
        dynamic_scan.validate_input(input_schema)?;
        Ok(dynamic_scan)
    }

    /// Validates the columns consumed by this scan against an upstream `input_schema`.
    ///
    /// Returns `Ok(())` when the base URL is valid and every configured column resolves with the
    /// required type and nullability.
    ///
    /// # Errors
    ///
    /// Returns an error when `base_url` is not hierarchical or does not end in `/`; when a required
    /// metadata column or a configured deletion-vector column is absent, has an incompatible type,
    /// or has invalid nullability; or when a file-constant column is absent from either schema, is
    /// a metadata column, or has different input and output types or nullability.
    pub fn validate_input(&self, input_schema: &SchemaRef) -> KernelResult<()> {
        static DELETION_VECTOR_DATA_TYPE: LazyLock<DataType> =
            LazyLock::new(|| DataType::from(DeletionVectorDescriptor::to_schema()));

        if self.base_url.cannot_be_a_base() || !self.base_url.path().ends_with('/') {
            return Err(KernelError::generic(format!(
                "dynamic scan: base URL `{}` must be hierarchical and end in `/`",
                self.base_url
            )));
        }

        Self::validate_required_column(input_schema, &self.path_column, &DataType::STRING)?;
        Self::validate_required_column(input_schema, &self.file_size_column, &DataType::LONG)?;
        Self::validate_required_column(input_schema, &self.last_modified_column, &DataType::LONG)?;
        Self::validate_file_constant_columns(
            input_schema,
            &self.schema,
            &self.file_constant_columns,
        )?;

        if let Some(dv_column) = &self.dv_column {
            let fields = input_schema.fields_of_path(dv_column).map_err(|err| {
                KernelError::generic(format!(
                    "dynamic scan: deletion-vector column `{dv_column}` is invalid: {err}"
                ))
            })?;
            let Some((field, _ancestors)) = fields.split_last() else {
                return Err(KernelError::internal_error(
                    "fields_of_path returned no fields",
                ));
            };
            let expected = &*DELETION_VECTOR_DATA_TYPE;
            if field.data_type() != expected {
                return Err(KernelError::generic(format!(
                    "dynamic scan: deletion-vector column `{dv_column}` must have type \
                     {expected}, found {}",
                    field.data_type()
                )));
            }
            if !field.is_nullable() {
                return Err(KernelError::generic(format!(
                    "dynamic scan: deletion-vector column `{dv_column}` must be nullable"
                )));
            }
        }

        Ok(())
    }

    fn validate_required_column(
        schema: &SchemaRef,
        column: &ColumnName,
        expected_type: &DataType,
    ) -> KernelResult<()> {
        let fields = schema.fields_of_path(column)?;
        let Some((field, ancestors)) = fields.split_last() else {
            return Err(KernelError::internal_error(
                "fields_of_path returned no fields",
            ));
        };
        if field.data_type() != expected_type {
            return Err(KernelError::generic(format!(
                "dynamic scan: column `{column}` must have type {expected_type}, found {}",
                field.data_type()
            )));
        }
        if field.is_nullable() || ancestors.iter().any(|field| field.is_nullable()) {
            return Err(KernelError::generic(format!(
                "dynamic scan: required column `{column}` is nullable"
            )));
        }
        Ok(())
    }

    fn validate_file_constant_columns(
        input_schema: &SchemaRef,
        output_schema: &SchemaRef,
        file_constant_columns: &[String],
    ) -> KernelResult<()> {
        for name in file_constant_columns {
            let Some(input_field) = input_schema.field(name) else {
                return Err(KernelError::generic(format!(
                    "dynamic scan file_constant source: column `{name}` not found; schema has \
                     {:?}",
                    Vec::from_iter(input_schema.fields().map(|field| field.name())),
                )));
            };
            if input_field.is_metadata_column() {
                return Err(KernelError::generic(format!(
                    "dynamic scan file_constant source: column `{name}` is a metadata column"
                )));
            }
            let Some(output_field) = output_schema.field(name) else {
                return Err(KernelError::generic(format!(
                    "dynamic scan file_constant: column `{name}` not found; schema has {:?}",
                    Vec::from_iter(output_schema.fields().map(|field| field.name())),
                )));
            };
            if output_field.is_metadata_column() {
                return Err(KernelError::generic(format!(
                    "dynamic scan file_constant: column `{name}` is a metadata column"
                )));
            }
            if input_field.data_type() != output_field.data_type()
                || input_field.is_nullable() != output_field.is_nullable()
            {
                return Err(KernelError::generic(format!(
                    "dynamic scan file_constant: column `{name}` must have the same type and \
                     nullability in input and output"
                )));
            }
        }
        Ok(())
    }
}

/// Groups input rows by `group_by` (a global aggregation over all rows when `group_by` is
/// empty) and computes one output column per [`Agg`] in `aggs`. The output `schema` lists the
/// group-by key columns first (in order), then the aggregate columns (in order).
///
/// Build an `Aggregate` with [`Aggregate::group_by`], which derives `schema` from the input
/// schema -- including each output column's name, type, and nullability.
///
/// # Output schema
///
/// - **Group keys** pass through verbatim: each key column keeps its input type, nullability, and
///   metadata.
/// - **Aggregate columns**: name, type, and nullability come from each [`Agg`] (see per-function
///   docs); use [`AggregateBuilder::aggregate_as`] to override the name. Aggregates that preserve
///   the input type also preserve its field metadata; fixed-LONG aggregates emit a bare field.
///
/// # SQL equivalent
///
/// ```sql
/// SELECT
///     <group_by fields>,
///     <aggs>
/// FROM input
/// GROUP BY <group_by fields>
/// ```
///
/// SQL grouping uses null-safe equals, so `(NULL, b)`, `(a, NULL)`, and `(NULL, NULL)` are all
/// different groups.
///
/// # Example
///
/// Each person's best and worst score across their bowling games:
///
/// ```text
/// Aggregate {
///     group_by: [name],
///     aggs: [max(score) AS high, min(score) AS low],
///     schema: { name: string, high: long, low: long },
/// }
/// ```
///
/// Input:
///
/// ```text
/// name    | score
/// --------+------
///  Alice  | 140
///  Bob    | 200
///  Alice  | 180
///  Bob    | 160
///  Alice  | 155
///  Charlie| 175
/// ```
///
/// Output:
///
/// ```text
/// name    | high | low
/// --------+------+-----
///  Bob    |  200 | 160
///  Charlie|  175 | 175
///  Alice  |  180 | 140
/// ```
///
/// An ungrouped aggregate (`group_by` empty) always emits one row. Over empty input that row holds
/// each agg's initial value (i.e. NULL for [`Agg::min`] and `0` for [`Agg::count`]). See individual
/// [`Agg`] docs for per-function initial values and NULL-handling semantics.
#[derive(Debug, Clone)]
pub struct Aggregate {
    /// Group-by key columns, emitted first in the output schema. Empty means a single global
    /// group over all input rows.
    pub group_by: Vec<ColumnName>,
    /// The aggregate columns, emitted after the group keys in the output schema.
    pub aggs: Vec<Agg>,
    /// Output schema: group-by key columns followed by aggregate columns.
    pub schema: SchemaRef,
}

impl Aggregate {
    /// Starts building an ungrouped [`Aggregate`] over `input_schema`. Add aggregators directly
    /// with [`aggregate`](AggregateBuilder::aggregate) or using named helpers
    /// (e.g. [`max`](AggregateBuilder::max)), and finalize the aggregate by calling
    /// [`build`](AggregateBuilder::build). The output schema follows aggregator insertion order.
    pub fn ungrouped(input_schema: SchemaRef) -> AggregateBuilder {
        Self::group_by(input_schema, std::iter::empty::<ColumnName>())
    }

    /// Starts building an [`Aggregate`] over `input_schema`, grouped by `grouping_keys`. Add
    /// aggregators directly with [`aggregate`](AggregateBuilder::aggregate) or using named helpers
    /// (e.g. [`max`](AggregateBuilder::max)), and finalize the aggregate by calling
    /// [`build`](AggregateBuilder::build). Grouping keys are emitted first in the output schema,
    /// followed by aggregators in insertion order.
    pub fn group_by(
        input_schema: SchemaRef,
        grouping_keys: impl CollectInto<Vec<ColumnName>>,
    ) -> AggregateBuilder {
        AggregateBuilder {
            input_schema,
            group_by: grouping_keys.collect_into(),
            aggs: Vec::new(),
        }
    }
}

/// An aggregate function and its operand column(s) within an [`Aggregate`] operator.
#[derive(Debug, Clone)]
pub enum Agg {
    /// Operand for [`Agg::min`].
    Min(ColumnName),
    /// Operand for [`Agg::max`].
    Max(ColumnName),
    /// Operand for [`Agg::sum`].
    Sum(ColumnName),
    /// Operand for [`Agg::count`].
    Count(ColumnName),
    /// [`Agg::count_star`] has no operands.
    CountStar,
    /// Operand for [`Agg::first_non_null`].
    FirstNonNull(ColumnName),
    /// Operands for [`Agg::min_non_null_by`].
    MinNonNullBy(NonNullByOperands),
    /// Operands for [`Agg::max_non_null_by`].
    MaxNonNullBy(NonNullByOperands),
    /// Operands for [`Agg::collect_list`].
    CollectList(CollectListOperands),
}

/// Operands for [`Agg::collect_list`].
#[derive(Debug, Clone)]
pub struct CollectListOperands {
    /// The column whose non-NULL values are collected.
    pub value: ColumnName,
    /// The maximum number of values kept per group.
    pub limit: u32,
}

/// Operands for [`Agg::min_non_null_by`] and [`Agg::max_non_null_by`].
#[derive(Debug, Clone)]
pub struct NonNullByOperands {
    pub value: ColumnName,
    pub null_sentinel: ColumnName,
    pub key: ColumnName,
}

impl Agg {
    /// Selects the first encountered non-null `value`, or NULL for empty/all-null input.
    ///
    /// The result retains the operand's type and is nullable. Struct validity determines
    /// presence; null children are preserved. Without an ordering contract, the selected row
    /// may depend on the executor's partition and merge order.
    pub fn first_non_null(value: impl Into<ColumnName>) -> Self {
        Self::FirstNonNull(value.into())
    }

    /// Like [`max`](Self::max), but selects the least non-NULL value in each group.
    ///
    /// ```text
    /// [3, NULL, 5, 1] -> 1
    /// [NULL, NULL]    -> NULL
    /// []              -> NULL
    /// ```
    pub fn min(value: impl Into<ColumnName>) -> Self {
        Self::Min(value.into())
    }

    /// The greatest non-NULL value in each group, or NULL if the group has no non-NULL value.
    /// The output is always nullable, with name and type matching `value`.
    ///
    /// ```text
    /// [3, NULL, 5, 1] -> 5
    /// [NULL, NULL]    -> NULL
    /// []              -> NULL
    /// ```
    pub fn max(value: impl Into<ColumnName>) -> Self {
        Self::Max(value.into())
    }

    /// The sum of non-NULL LONG values in each group, or NULL if the group has no non-NULL value.
    /// The output is always a nullable LONG, with default name matching `value`.
    ///
    /// ```text
    /// [3, NULL, 5, 1] -> 9
    /// [NULL, NULL]    -> NULL
    /// []              -> NULL
    /// ```
    pub fn sum(value: impl Into<ColumnName>) -> Self {
        Self::Sum(value.into())
    }

    /// The number of non-NULL values in `value` for each group. The output is always a non-nullable
    /// LONG, with default name matching `value`.
    ///
    /// ```text
    /// [3, NULL, 5, 1] -> 3
    /// [NULL, NULL]    -> 0
    /// []              -> 0
    /// ```
    pub fn count(value: impl Into<ColumnName>) -> Self {
        Self::Count(value.into())
    }

    /// The number of input rows in each group (`COUNT(*)`). The output is always a non-nullable
    /// LONG named `count` by default.
    ///
    /// ```text
    /// [3, NULL, 5, 1] -> 4
    /// [NULL, NULL]    -> 2
    /// []              -> 0
    /// ```
    pub fn count_star() -> Self {
        Self::CountStar
    }

    /// Up to `limit` non-NULL values of `value` in each group, as an ARRAY in unspecified order.
    /// The output is a non-nullable ARRAY of `value`'s type with non-NULL elements, with default
    /// name matching `value`.
    ///
    /// - NULL values are skipped. A group without a non-NULL value yields an empty array, as does
    ///   an ungrouped aggregate over empty input. A `limit` of 0 always yields empty arrays.
    /// - Each array has exactly `min(n, limit)` elements, where `n` is the number of non-NULL
    ///   values in the group. When `n > limit`, which values are kept is unspecified. Callers that
    ///   must detect overflow collect one more value than they need: an array of `limit` elements
    ///   may have dropped values.
    /// - An executor may keep at most `limit` values per partial state, so memory per group is
    ///   bounded.
    ///
    /// ```text
    /// limit 2: [3, NULL, 5, 1] -> any two of 3, 5, 1, e.g. [5, 3]
    /// limit 2: [NULL, NULL]    -> []
    /// limit 2: []              -> []
    /// ```
    ///
    /// Possible SQL translations. Each keeps NULLs out of the result and yields an empty array,
    /// not NULL, for a group without a non-NULL value. The `min_by` and `arg_min` forms keep at
    /// most `limit` values per group but need `limit >= 1`; Spark caps it at 100,000.
    ///
    /// ```sql
    /// -- Spark 4.2+
    /// coalesce(min_by(value, 0, limit) FILTER (WHERE value IS NOT NULL), array())
    /// -- Older Spark, which collects every value before slicing
    /// slice(collect_list(value), 1, limit)
    /// -- Trino
    /// coalesce(min_by(value, 0, limit) FILTER (WHERE value IS NOT NULL), ARRAY[])
    /// -- DuckDB, whose arg_min skips NULL values
    /// coalesce(arg_min(value, 0, limit), [])
    /// -- BigQuery
    /// IFNULL(ARRAY_AGG(value IGNORE NULLS LIMIT limit), [])
    /// ```
    pub fn collect_list(value: impl Into<ColumnName>, limit: u32) -> Self {
        Self::CollectList(CollectListOperands {
            value: value.into(),
            limit,
        })
    }

    /// Like [`max_non_null_by`](Self::max_non_null_by), but selects the `value` from the qualifying
    /// row with the *least* `key`.
    pub fn min_non_null_by(
        value: impl Into<ColumnName>,
        null_sentinel: impl Into<ColumnName>,
        key: impl Into<ColumnName>,
    ) -> Self {
        Self::MinNonNullBy(NonNullByOperands {
            value: value.into(),
            null_sentinel: null_sentinel.into(),
            key: key.into(),
        })
    }

    /// The `value` from a row with the greatest `key` where `null_sentinel` and `key` are both
    /// non-NULL. Returns NULL if no qualifying row exists. A winning `value` may itself be NULL. It
    /// is unspecified which of multiple rows with greatest `key` provides the winning `value`. The
    /// output is always nullable, with name and type matching `value`.
    ///
    /// ```text
    ///  key | sentinel | value  ->  NULL
    /// -----+----------+------
    ///    1 | present  | a
    ///    3 | present  | c
    ///    5 | present  | NULL       (greatest qualifying key; NULL value is retained)
    ///    7 | NULL     | d          (ignored: NULL sentinel)
    /// NULL | present  | e          (ignored: NULL key)
    ///
    /// (no rows)        ->  NULL
    /// ```
    ///
    /// Most systems with a native `max_by` only provide a two-arg form that considers all rows with
    /// non-NULL keys. The sentinel check can be added manually in one of two ways:
    ///
    /// ```sql
    /// -- FILTER that drops NULL-sentinel rows before aggregating
    /// max_by(value, key) FILTER (WHERE sentinel IS NOT NULL)
    ///
    /// -- NULL out the key when sentinel is NULL, which max_by then ignores. Use this where
    /// -- FILTER is unavailable, such as a DataFrame API with no filtered-aggregate form.
    /// max_by(value, CASE WHEN sentinel IS NOT NULL THEN key END)
    /// ```
    ///
    /// In systems without `max_by`, it can also be expressed using window functions, with the
    /// caveat that window functions don't work correctly for ungrouped aggs over empty input
    /// (produces no rows when it should produce one row containing initial agg values):
    ///
    /// ```sql
    /// SELECT
    ///     <group_by columns>,
    ///     value
    /// FROM (
    ///     SELECT
    ///         value,
    ///         <group_by columns>,
    ///         ROW_NUMBER() OVER (
    ///             PARTITION BY <group_by columns>
    ///             ORDER BY key DESC
    ///         ) AS rn
    ///     FROM input
    ///     WHERE key IS NOT NULL AND null_sentinel IS NOT NULL
    /// ) WHERE rn = 1
    /// ```
    pub fn max_non_null_by(
        value: impl Into<ColumnName>,
        null_sentinel: impl Into<ColumnName>,
        key: impl Into<ColumnName>,
    ) -> Self {
        Self::MaxNonNullBy(NonNullByOperands {
            value: value.into(),
            null_sentinel: null_sentinel.into(),
            key: key.into(),
        })
    }

    /// Derives this aggregate's output [`StructField`] over `input_schema`, validating that every
    /// operand column resolves.
    pub(crate) fn output_field(
        &self,
        input_schema: &StructType,
        alias: Option<String>,
    ) -> KernelResult<StructField> {
        // `output_data_type: None` preserves the input field's type and metadata; `Some` overrides
        // the type and strips metadata (new column).
        let resolve = |value: &ColumnName, output_data_type: Option<DataType>, nullable: bool| {
            let field = input_schema.field_at(value)?;
            let (data_type, metadata) = match output_data_type {
                Some(data_type) => (data_type, HashMap::new()),
                None => (field.data_type.clone(), field.metadata.clone()),
            };
            Ok(StructField {
                // Without clone, we capture `alias` by value and `CountStar` arm can't use it
                name: alias.clone().unwrap_or_else(|| field.name.clone()),
                data_type,
                metadata,
                nullable,
            })
        };
        match self {
            Agg::Min(value) | Agg::Max(value) | Agg::FirstNonNull(value) => {
                resolve(value, None, true)
            }
            Agg::Sum(value) => {
                if input_schema.field_at(value)?.data_type() != &DataType::LONG {
                    return Err(KernelError::schema("SUM requires a LONG operand"));
                }
                resolve(value, Some(DataType::LONG), true)
            }
            Agg::Count(value) => resolve(value, Some(DataType::LONG), false),
            Agg::CountStar => Ok(StructField::not_null(
                alias.unwrap_or_else(|| "count".to_string()),
                DataType::LONG,
            )),
            Agg::CollectList(operands) => {
                let element_type = input_schema.field_at(&operands.value)?.data_type().clone();
                let array = ArrayType::new(element_type, false);
                resolve(&operands.value, Some(array.into()), false)
            }
            Agg::MinNonNullBy(operands) | Agg::MaxNonNullBy(operands) => {
                let _ = input_schema.field_at(&operands.key)?;
                let _ = input_schema.field_at(&operands.null_sentinel)?;
                resolve(&operands.value, None, true)
            }
        }
    }
}

/// Builds an [`Aggregate`] over an input schema, deriving the output schema from the group keys
/// and aggregators.
///
/// Created by [`Aggregate::group_by`], which fixes the group keys. Aggregators are then collected
/// by the named helpers or [`aggregate`](Self::aggregate); [`build`](Self::build) resolves keys and
/// aggregators against the input schema; derives each output column's name, type and nullability
/// from its [`Agg`] or group-by column; and validates that all output column names are unique.
#[derive(Debug)]
pub struct AggregateBuilder {
    input_schema: SchemaRef,
    group_by: Vec<ColumnName>,
    aggs: Vec<(Agg, Option<String>)>,
}

impl AggregateBuilder {
    /// Adds the first non-null `value` to the aggregate output, preserving its name and type.
    pub fn first_non_null(self, value: impl Into<ColumnName>) -> Self {
        self.aggregate(Agg::first_non_null(value))
    }

    /// Adds an aggregate column, emitted after the group keys in call order, using each [`Agg`]'s
    /// default output name (see the per-function docs). Prefer the named helpers for the common
    /// case (e.g. [`max`](Self::max); use [`aggregate_as`](Self::aggregate_as) to override the
    /// output name.
    pub fn aggregate(mut self, agg: Agg) -> Self {
        self.aggs.push((agg, None));
        self
    }

    /// Like [`aggregate`](Self::aggregate), but with the specified output name.
    pub fn aggregate_as(mut self, agg: Agg, name: impl Into<String>) -> Self {
        self.aggs.push((agg, Some(name.into())));
        self
    }

    /// Adds an unaliased [`Agg::min`] over `value`.
    pub fn min(self, value: impl Into<ColumnName>) -> Self {
        self.aggregate(Agg::min(value))
    }

    /// Adds an unaliased [`Agg::max`] over `value`.
    pub fn max(self, value: impl Into<ColumnName>) -> Self {
        self.aggregate(Agg::max(value))
    }

    /// Adds an unaliased [`Agg::sum`] over `value`.
    pub fn sum(self, value: impl Into<ColumnName>) -> Self {
        self.aggregate(Agg::sum(value))
    }

    /// Adds an unaliased [`Agg::count`] over `value`.
    pub fn count(self, value: impl Into<ColumnName>) -> Self {
        self.aggregate(Agg::count(value))
    }

    /// Adds an unaliased [`Agg::count_star`].
    pub fn count_star(self) -> Self {
        self.aggregate(Agg::count_star())
    }

    /// Adds an unaliased [`Agg::min_non_null_by`] over `value`, qualifying rows with
    /// `null_sentinel` and keyed on `key`.
    pub fn min_non_null_by(
        self,
        value: impl Into<ColumnName>,
        null_sentinel: impl Into<ColumnName>,
        key: impl Into<ColumnName>,
    ) -> Self {
        self.aggregate(Agg::min_non_null_by(value, null_sentinel, key))
    }

    /// Adds an unaliased [`Agg::max_non_null_by`] over `value`, qualifying rows with
    /// `null_sentinel` and keyed on `key`.
    pub fn max_non_null_by(
        self,
        value: impl Into<ColumnName>,
        null_sentinel: impl Into<ColumnName>,
        key: impl Into<ColumnName>,
    ) -> Self {
        self.aggregate(Agg::max_non_null_by(value, null_sentinel, key))
    }

    /// Resolves group keys and aggregators against the input schema and builds the [`Aggregate`].
    ///
    /// # Errors
    ///
    /// Returns an error if a group key or an aggregate's operand column is not found in the input
    /// schema, if a sum operand is not LONG, or if two output columns would share a name
    /// (case-insensitive).
    pub fn build(self) -> KernelResult<Aggregate> {
        let mut fields = Vec::with_capacity(self.group_by.len() + self.aggs.len());
        for key in &self.group_by {
            fields.push(self.input_schema.field_at(key)?.clone());
        }
        let mut aggs = Vec::with_capacity(self.aggs.len());
        for (agg, alias) in self.aggs {
            fields.push(agg.output_field(&self.input_schema, alias)?);
            aggs.push(agg);
        }
        // NOTE: `StructType::try_new` rejects duplicate (case-insensitive) output column names.
        Ok(Aggregate {
            group_by: self.group_by,
            aggs,
            schema: Arc::new(StructType::try_new(fields)?),
        })
    }
}

impl TryFrom<AggregateBuilder> for Aggregate {
    type Error = KernelError;

    fn try_from(builder: AggregateBuilder) -> KernelResult<Self> {
        builder.build()
    }
}

/// Exclusive prefix sum of one LONG input column, appended as a new output column with the same
/// nullability as the input (respecting parent column nullability). All other input columns pass
/// through unchanged.
///
/// # Semantics
///
/// The output for row `i` is `start + SUM(input[0..i])`, or `start` for `i=0`. NULL inputs do not
/// contribute and produce NULL outputs for their respective rows. Zero-valued inputs are valid but
/// produce duplicate outputs (because they do not increase the value of the sum). Input rows are
/// consumed exactly once in any order and output rows can be produced in any order. Executors
/// must fail if `start + SUM(input)` over all non-NULL rows overflows i64, even though that final
/// total is not emitted.
///
/// # Output schema
///
/// `schema` is the input schema with one appended LONG column named `output`. That column's
/// nullability is true if the `input` field or any of its ancestor structs is nullable.
///
/// # Example
///
/// ```text
/// PrefixSum { input: numRecords, output: offset, start: 0, schema: { path, numRecords, offset } }
/// ```
///
/// One valid output (encounter order):
///
/// ```text
/// path | numRecords | offset
/// -----+------------+-------
///  a   |         10 |      0
///  b   |       NULL |   NULL
///  c   |          0 |     10
///  d   |          0 |     10
///  e   |          5 |     10
///  f   |         20 |     15
/// ```
/// This produces the ranges `[0..10, 10..10, 10..10, 10..15, 15..35]`.
///
/// Another valid output (input and output rows both permuted):
///
/// ```text
/// path | numRecords | offset
/// -----+------------+-------
///  b   |       NULL |   NULL
///  f   |         20 |     0
///  a   |         10 |     25
///  d   |          0 |     20
///  c   |          0 |     25
///  e   |          5 |     20
/// ```
/// This produces the ranges `[0..20, 20..20, 20..25, 25..25, 25..35]`.
///
/// With `start: 100`, every non-NULL offset in this second example shifts by 100, producing the
/// ranges `[100..120, 120..120, 120..125, 125..125, 125..135]`.
#[derive(Debug, Clone)]
pub struct PrefixSum {
    /// LONG column to accumulate. May be nested (e.g. `stats.numRecords`).
    pub input: ColumnName,
    /// Name of the new top-level LONG column holding exclusive prefixes.
    pub output: String,
    /// Initial value of the running sum. [`Self::try_new`] sets it to `0`; use
    /// [`Self::with_start`] to change it. A start derived from table state (e.g. the row ID
    /// high-water mark) requires rebuilding the plan when that state changes.
    pub start: i64,
    /// Input schema with [`Self::output`] appended.
    pub schema: SchemaRef,
}

impl PrefixSum {
    /// Builds a [`PrefixSum`] that appends exclusive prefixes of `input` as `output`.
    ///
    /// # Errors
    ///
    /// Returns an error if `input` is absent from `input_schema`, is not LONG, or if appending
    /// `output` would duplicate a top-level field name (case-insensitive).
    pub fn try_new(
        input_schema: &StructType,
        input: impl Into<ColumnName>,
        output: impl Into<String>,
    ) -> KernelResult<Self> {
        let input = input.into();
        let output = output.into();
        let fields = input_schema.fields_of_path(&input)?;
        let field = fields[fields.len() - 1];
        if field.data_type() != &DataType::LONG {
            return Err(KernelError::generic(format!(
                "prefix sum: input `{input}` must be LONG, got {}",
                field.data_type()
            )));
        }
        let schema = Arc::new(input_schema.add([StructField::new(
            output.clone(),
            DataType::LONG,
            fields.iter().any(|field| field.nullable),
        )])?);
        Ok(Self {
            input,
            output,
            start: 0,
            schema,
        })
    }

    /// Sets [`Self::start`].
    #[must_use]
    pub fn with_start(self, start: i64) -> Self {
        Self { start, ..self }
    }
}

/// Performs a semi join between two inputs, `inputs.len() == 2`, the child
/// nodes are `[probe, build]` in this order. It emits a subset of probe rows;
/// the build side acts as a filter and never contributes columns. This is
/// analogous to a SQL `SEMI JOIN` (`inverted = false`) or `ANTI JOIN`
/// (`inverted = true`). A semi join finds all probe rows that are present in
/// the build side, and an anti join finds all probe rows **not** present in the
/// build side. This is analogous to set intersection and set difference,
/// respectively.
///
/// The output schema is the same as the probe input's schema.
///
/// A probe row matches a build row when the two columns of every [`JoinKey`] are equal. Keys
/// compare with null-safe equality: a NULL key matches a NULL key, like SQL `IS NOT DISTINCT FROM`.
///
/// # Example
///
/// ```text
/// SemiJoin { keys: [JoinKey { probe: "path", build: "path", key_type: String }] }
///
/// probe               build
/// path | version      path
/// -----+--------      ----
///  a   |   1           b
///  b   |   2           d
///  c   |   3
///
/// output (inverted = false, semi join: probe rows whose path is in build):
/// path | version
/// -----+--------
///  b   |   2
///
/// output (inverted = true, anti join: probe rows whose path is not in build):
/// path | version
/// -----+--------
///  a   |   1
///  c   |   3
/// ```
#[derive(Debug, Clone)]
pub struct SemiJoin {
    pub inverted: bool,
    pub keys: Vec<JoinKey>,
}

/// A probe column and a build column of a [`SemiJoin`] or [`InnerJoin`] that are compared for
/// equality. Both columns have the same [`JoinKeyType`], which [`JoinKey::try_new`] checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinKey {
    probe: ColumnName,
    build: ColumnName,
    key_type: JoinKeyType,
}

impl JoinKey {
    /// Pairs the `probe` column of `probe_schema` with the `build` column of `build_schema`.
    ///
    /// Produces an error when either column is absent from its schema, has a type with no
    /// [`JoinKeyType`], or has a key type that differs from the other column's.
    pub fn try_new(
        probe: ColumnName,
        build: ColumnName,
        probe_schema: &StructType,
        build_schema: &StructType,
    ) -> KernelResult<Self> {
        let probe_type = probe_schema.field_at(&probe)?.data_type();
        let build_type = build_schema.field_at(&build)?.data_type();
        let key_type_of = |column: &ColumnName, data_type: &DataType| {
            JoinKeyType::from_data_type(data_type).map_err(|unsupported| {
                KernelError::generic(format!(
                    "join: key `{column}` has type {data_type}; {unsupported} is not a supported \
                     join key type"
                ))
            })
        };
        let key_type = key_type_of(&probe, probe_type)?;
        if key_type_of(&build, build_type)? != key_type {
            return Err(KernelError::generic(format!(
                "join: probe key `{probe}` has type {probe_type} but build key `{build}` has type \
                 {build_type}; key types must match exactly",
            )));
        }
        Ok(Self {
            probe,
            build,
            key_type,
        })
    }

    /// The probe-side column.
    pub fn probe(&self) -> &ColumnName {
        &self.probe
    }

    /// The build-side column.
    pub fn build(&self) -> &ColumnName {
        &self.build
    }

    /// The type shared by both columns.
    pub fn key_type(&self) -> &JoinKeyType {
        &self.key_type
    }

    /// Pairs `probe_keys[i]` with `build_keys[i]` into one [`JoinKey`] each.
    ///
    /// Produces an error when the key counts differ or a pair does not form a [`JoinKey`].
    pub(crate) fn try_new_from_pairs(
        probe_keys: Vec<ColumnName>,
        build_keys: Vec<ColumnName>,
        probe_schema: &StructType,
        build_schema: &StructType,
    ) -> KernelResult<Vec<Self>> {
        if probe_keys.len() != build_keys.len() {
            return Err(KernelError::schema(format!(
                "join: {} probe key(s) {probe_keys:?} but {} build key(s) {build_keys:?}, they \
                 must match in length",
                probe_keys.len(),
                build_keys.len(),
            )));
        }
        probe_keys
            .into_iter()
            .zip(build_keys)
            .map(|(probe, build)| Self::try_new(probe, build, probe_schema, build_schema))
            .collect()
    }
}

/// The type of a [`JoinKey`]: a boolean, integer, or string, or a struct of join key types. Every
/// executor compares these the same way; other types, such as floating-point types with their NaN
/// and signed zeros, cannot be join keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinKeyType {
    Boolean,
    Byte,
    Short,
    Integer,
    Long,
    String,
    /// A struct compared field by field. Two struct key types match only with the same field
    /// names and types in the same order; field nullability is not part of a join key type.
    Struct(Vec<JoinKeyField>),
}

/// A field of a [`JoinKeyType::Struct`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinKeyField {
    pub name: String,
    pub key_type: JoinKeyType,
}

impl JoinKeyType {
    /// The join key type of `data_type`, or the first type within `data_type` that has none.
    fn from_data_type(data_type: &DataType) -> Result<Self, &DataType> {
        let key_type = match data_type {
            DataType::Primitive(PrimitiveType::Boolean) => Self::Boolean,
            DataType::Primitive(PrimitiveType::Byte) => Self::Byte,
            DataType::Primitive(PrimitiveType::Short) => Self::Short,
            DataType::Primitive(PrimitiveType::Integer) => Self::Integer,
            DataType::Primitive(PrimitiveType::Long) => Self::Long,
            DataType::Primitive(PrimitiveType::String) => Self::String,
            DataType::Struct(fields) => Self::Struct(
                fields
                    .fields()
                    .map(|field| {
                        let key_type = Self::from_data_type(field.data_type())?;
                        Ok(JoinKeyField {
                            name: field.name().clone(),
                            key_type,
                        })
                    })
                    .collect::<Result<_, &DataType>>()?,
            ),
            unsupported => return Err(unsupported),
        };
        Ok(key_type)
    }
}

/// Joins two inputs one to one on equal keys.
///
/// The child nodes are `[probe, build]` in this order, so `inputs.len() == 2`. The join emits one
/// row for each key present on both sides, built from the probe row followed by the build row.
/// This is analogous to a SQL `INNER JOIN` on unique keys.
///
/// The output `schema` lists all probe fields followed by all build fields.
/// [`InnerJoin::try_new`] derives it and rejects inputs that share a top-level field name
/// (case-insensitive), so callers project away or rename clashing columns first.
///
/// # Key semantics
///
/// - A probe row matches a build row when the two columns of every [`JoinKey`] are equal.
/// - Keys compare with null-safe equality, as in [`SemiJoin`]: a NULL key matches a NULL key, like
///   SQL `IS NOT DISTINCT FROM`. Struct keys compare field by field with the same rule, and a
///   nested key under a NULL struct is NULL. To drop NULL keys as SQL `=` does, filter them out
///   before the join.
///
/// # Implementation Contract
///
/// Each input has at most one row per key, so the output never has more rows than either input.
/// The plan producer guarantees this. NULL is a key value, so each side has at most one row with a
/// NULL key. The result for a duplicate key on either side is unspecified. Executors may handle it
/// in any way, such as returning an error or emitting any one of the matching rows.
///
/// # Example
///
/// ```text
/// InnerJoin { keys: [JoinKey { probe: "path", build: "file", key_type: String }] }
///
/// probe               build
/// path | size         file | dv
/// -----+-----         -----+----
///  a   |  10           b   | x
///  b   |  20           c   | y
/// NULL |  30          NULL | z
///
/// output (keys present on both sides, NULL matches NULL):
/// path | size | file | dv
/// -----+------+------+----
///  b   |  20  |  b   | x
/// NULL |  30  | NULL | z
/// ```
#[derive(Debug, Clone)]
pub struct InnerJoin {
    pub keys: Vec<JoinKey>,
    pub schema: SchemaRef,
}

impl InnerJoin {
    /// Builds an [`InnerJoin`] of `probe_schema` and `build_schema` on the paired keys.
    ///
    /// # Errors
    ///
    /// Returns an error if no keys are given, the key counts differ, a key does not form a
    /// [`JoinKey`], or both inputs have a top-level field with the same name (case-insensitive).
    pub fn try_new(
        probe_schema: &StructType,
        build_schema: &StructType,
        probe_keys: impl IntoIterator<Item = ColumnName>,
        build_keys: impl IntoIterator<Item = ColumnName>,
    ) -> KernelResult<Self> {
        let probe_keys = Vec::from_iter(probe_keys);
        if probe_keys.is_empty() {
            return Err(KernelError::schema("inner join: requires at least one key"));
        }
        let build_keys = Vec::from_iter(build_keys);
        let keys = JoinKey::try_new_from_pairs(probe_keys, build_keys, probe_schema, build_schema)?;
        let schema = Arc::new(probe_schema.add(build_schema.fields().cloned())?);
        Ok(Self { keys, schema })
    }
}

/// The unordered bag union of one or more input relations. All rows of all inputs appear in the
/// output, in arbitrary order. All input schemas must agree, and the output schema
/// is the common schema of the inputs.
///
/// # Example
///
/// `UnionAll` over two relations with schema `{ id: int }`:
///
/// ```text
/// input 0:
/// id
/// --
///  1
///  2
///  3
///
/// input 1:
/// id
/// --
///  3
///  4
///  5
///
/// output (arbitrary order; bag semantics keep the duplicate 3):
/// id
/// --
///  4
///  1
///  3
///  2
///  5
///  3
/// ```
#[derive(Debug, Clone)]
pub struct UnionAll;

/// Errors unless `base_url` is a hierarchical directory URL ending in `/`, without a query or
/// fragment. Shared by construction-time and plan-build-time validation.
pub(crate) fn validate_base_url(base_url: &Url) -> KernelResult<()> {
    if base_url.cannot_be_a_base()
        || !base_url.path().ends_with('/')
        || base_url.query().is_some()
        || base_url.fragment().is_some()
    {
        return Err(KernelError::generic(
            "WriteMultiFileParquet base URL must be hierarchical, end in `/`, \
             and have no query or fragment",
        ));
    }
    Ok(())
}
/// Resolves descriptor and statistic fields, requiring consistent statistics across inputs.
pub(crate) fn derive_write_output_schema<'a>(
    input_schema: &SchemaRef,
    remaining_input_schemas: impl IntoIterator<Item = &'a SchemaRef>,
    stats_agg: &[StatsAgg],
    descriptor_schema: &SchemaRef,
) -> KernelResult<SchemaRef> {
    if stats_agg.is_empty() {
        return Ok(descriptor_schema.clone());
    }
    let stats_schema = stats_agg
        .iter()
        .fold(
            Aggregate::ungrouped(input_schema.clone()),
            |builder, stats| builder.aggregate_as(stats.agg.clone(), &stats.name),
        )
        .build()?
        .schema;
    // Input field metadata may differ, but statistics must have identical output metadata.
    for input_schema in remaining_input_schemas {
        for (stats, output) in stats_agg.iter().zip(stats_schema.fields()) {
            let field = stats
                .agg
                .output_field(input_schema, Some(stats.name.clone()))?;
            if &field != output {
                return Err(KernelError::schema(
                    "Write statistics must match every input",
                ));
            }
        }
    }
    Ok(Arc::new(
        descriptor_schema.add(stats_schema.fields().cloned())?,
    ))
}

#[cfg(test)]
mod tests {
    use delta_kernel_derive::{IntoStructData, ToSchema, TryFromStructData};

    use super::*;
    use crate::expressions::column_name;
    use crate::schema::{DataType, MetadataValue, StructField, schema, schema_ref};
    use crate::unit_test_utils::assert_result_error_with_message;

    /// Builds a flat `LONG` schema from `(name, nullable)` pairs.
    fn schema(fields: &[(&str, bool)]) -> SchemaRef {
        Arc::new(StructType::new_unchecked(fields.iter().map(
            |(name, nullable)| StructField::new(*name, DataType::LONG, *nullable),
        )))
    }

    #[test]
    fn output_lists_group_keys_then_aggregates_in_order() {
        let input = schema(&[("g", false), ("a", true), ("b", true)]);
        let agg = Aggregate::group_by(input, [column_name!("g")])
            .max(column_name!("a"))
            .min(column_name!("b"))
            .build()
            .unwrap();
        let names: Vec<&str> = agg.schema.fields().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["g", "a", "b"]);
    }

    /// Group keys and type-preserving aggregates keep input field metadata; only nullability
    /// changes. Fixed-LONG aggregates build a fresh field and so carry no metadata.
    #[test]
    fn output_fields_preserve_input_field_metadata() {
        let metadata = [("k", MetadataValue::Number(7))];
        let input = schema_ref! {
            (StructField::not_null("g", DataType::LONG).with_metadata(metadata.clone())),
            (StructField::not_null("a", DataType::LONG).with_metadata(metadata.clone())),
            (StructField::not_null("s", DataType::LONG).with_metadata(metadata)),
        };
        let agg = Aggregate::group_by(input, [column_name!("g")])
            .max(column_name!("a"))
            .sum(column_name!("s"))
            .build()
            .unwrap();

        let key = agg.schema.field("g").unwrap();
        assert!(!key.nullable);
        assert_eq!(key.metadata()["k"], MetadataValue::Number(7));
        let max = agg.schema.field("a").unwrap();
        assert!(max.nullable);
        assert_eq!(max.metadata()["k"], MetadataValue::Number(7));
        assert!(agg.schema.field("s").unwrap().metadata().is_empty());
    }

    /// Output nullability is fixed by the aggregate kind, independent of input nullability.
    #[rstest::rstest]
    #[case::min(Agg::min(column_name!("a")), "a", true)]
    #[case::max(Agg::max(column_name!("a")), "a", true)]
    #[case::sum(Agg::sum(column_name!("a")), "a", true)]
    #[case::count(Agg::count(column_name!("a")), "a", false)]
    #[case::count_star(Agg::count_star(), "count", false)]
    #[case::min_non_null_by(
        Agg::min_non_null_by(column_name!("a"), column_name!("s"), column_name!("v")),
        "a",
        true
    )]
    #[case::max_non_null_by(
        Agg::max_non_null_by(column_name!("a"), column_name!("s"), column_name!("v")),
        "a",
        true
    )]
    fn agg_output_nullability(
        #[case] agg: Agg,
        #[case] name: &str,
        #[case] nullable: bool,
        #[values(true, false)] value_nullable: bool,
    ) {
        let input = schema(&[("a", value_nullable), ("s", true), ("v", true)]);
        let built = Aggregate::ungrouped(input).aggregate(agg).build().unwrap();
        let field = built.schema.field(name).unwrap();
        assert_eq!(field.nullable, nullable);
        assert_eq!(field.data_type(), &DataType::LONG);
    }

    #[test]
    fn alias_overrides_default_output_name() {
        let input = schema(&[("a", true)]);
        let agg = Aggregate::group_by(input, [])
            .aggregate_as(Agg::max(column_name!("a")), "a_max")
            .build()
            .unwrap();
        assert!(agg.schema.field("a_max").is_some());
        assert!(agg.schema.field("a").is_none());
    }

    #[test]
    fn duplicate_output_names_are_rejected() {
        let input = schema(&[("a", true)]);
        // min and max of the same column collide on the default name "a".
        let result = Aggregate::group_by(input, [])
            .min(column_name!("a"))
            .max(column_name!("a"))
            .build();
        assert_result_error_with_message(result, "Duplicate field name");
    }

    #[test]
    fn distinct_aliases_resolve_min_max_collision() {
        let input = schema(&[("a", true)]);
        let agg = Aggregate::group_by(input, [])
            .aggregate_as(Agg::min(column_name!("a")), "a_min")
            .aggregate_as(Agg::max(column_name!("a")), "a_max")
            .build()
            .unwrap();
        let names: Vec<&str> = agg.schema.fields().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["a_min", "a_max"]);
    }

    #[rstest::rstest]
    #[case::missing_value_column(false)]
    #[case::missing_group_key(true)]
    fn build_rejects_missing_column(#[case] missing_in_key: bool) {
        let input = schema(&[("a", true)]);
        let (keys, value) = if missing_in_key {
            (vec![column_name!("missing")], column_name!("a"))
        } else {
            (vec![], column_name!("missing"))
        };
        let result = Aggregate::group_by(input, keys).max(value).build();
        assert_result_error_with_message(result, "missing");
    }

    /// A `*_non_null_by` aggregate whose key column is absent is rejected, even with no group keys
    /// (i.e. the validation does not ride on the grouped/nullability path).
    #[test]
    fn build_rejects_missing_non_null_by_key() {
        let input = schema(&[("a", true)]);
        let result = Aggregate::group_by(input, [])
            .max_non_null_by(
                column_name!("a"),
                column_name!("a"),
                column_name!("missing"),
            )
            .build();
        assert_result_error_with_message(result, "missing");
    }

    #[test]
    fn build_rejects_missing_non_null_by_sentinel_column() {
        let input = schema(&[("a", true), ("v", true)]);
        let result = Aggregate::group_by(input, [])
            .max_non_null_by(
                column_name!("a"),
                column_name!("missing"),
                column_name!("v"),
            )
            .build();
        assert_result_error_with_message(result, "missing");
    }

    #[derive(Clone, Debug, PartialEq, ToSchema, IntoStructData, TryFromStructData)]
    struct Address {
        city: String,
    }

    #[derive(Clone, Debug, PartialEq, ToSchema, IntoStructData, TryFromStructData)]
    struct Person {
        id: i32,
        address: Address,
    }

    #[test]
    fn values_from_iter_peels_top_level_and_keeps_nested_struct() {
        let values = Values::from_iter([Person {
            id: 1,
            address: Address { city: "NYC".into() },
        }]);

        assert_eq!(
            values
                .schema
                .fields()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            ["id", "address"]
        );
        assert_eq!(values.rows.len(), 1);
        assert_eq!(values.rows[0].len(), 2);
        assert_eq!(values.rows[0][0], Scalar::Integer(1));
        let Scalar::Struct(address) = &values.rows[0][1] else {
            panic!("expected nested Struct for address");
        };
        assert_eq!(address.values(), &[Scalar::String("NYC".into())]);
    }

    #[test]
    fn values_from_iter_empty_still_carries_schema() {
        let values: Values = std::iter::empty::<Person>().collect();
        assert!(values.rows.is_empty());
        assert_eq!(values.schema.num_fields(), 2);
    }

    #[test]
    fn values_round_trips_through_vec() {
        let people = vec![
            Person {
                id: 1,
                address: Address { city: "NYC".into() },
            },
            Person {
                id: 2,
                address: Address { city: "SF".into() },
            },
        ];
        let values = Values::from_iter(people.clone());
        assert_eq!(Vec::<Person>::try_from(values).unwrap(), people);
    }

    #[test]
    fn values_conversion_adds_row_index_to_error_path() {
        let mut values = Values::from_iter([Person {
            id: 1,
            address: Address { city: "NYC".into() },
        }]);
        values.rows[0][0] = Scalar::from("not an integer");
        assert_result_error_with_message(
            Vec::<Person>::try_from(values),
            "[0].id: expected i32, found string",
        );
    }
    #[rstest::rstest]
    #[case::top_level(column_name!("numRecords"), false)]
    #[case::non_null_parent(column_name!("required.numRecords"), false)]
    #[case::nullable_parent(column_name!("optional.numRecords"), true)]
    #[case::non_null_ancestors(column_name!("required.required.numRecords"), false)]
    #[case::nullable_parent_under_non_null_ancestor(
        column_name!("required.optional.numRecords"), true
    )]
    #[case::nullable_ancestor_over_non_null_parent(
        column_name!("optional.required.numRecords"), true
    )]
    #[case::nullable_ancestors(column_name!("optional.optional.numRecords"), true)]
    fn prefix_sum_appends_long_output_matching_path_nullability(
        #[case] column: ColumnName,
        #[case] ancestor_nullable: bool,
        #[values(true, false)] leaf_nullable: bool,
    ) {
        let field = StructField::new("numRecords", DataType::LONG, leaf_nullable);
        let leaf = schema! { (field.clone()), };
        let nested = schema! {
            (field.clone()),
            not_null "required": (leaf.clone()),
            nullable "optional": (leaf),
        };
        let input = schema_ref! {
            not_null "path": STRING,
            (field),
            not_null "required": (nested.clone()),
            nullable "optional": (nested),
        };
        let prefix = PrefixSum::try_new(input.as_ref(), column.clone(), "offset").unwrap();
        let names: Vec<&str> = prefix.schema.fields().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            ["path", "numRecords", "required", "optional", "offset"]
        );
        let offset = prefix.schema.field("offset").unwrap();
        assert_eq!(offset.data_type(), &DataType::LONG);
        assert_eq!(offset.nullable, leaf_nullable || ancestor_nullable);
        assert_eq!(prefix.output, "offset");
        assert_eq!(prefix.input, column);
        assert_eq!(prefix.start, 0);
    }

    #[test]
    fn prefix_sum_rejects_non_long_input() {
        let input = Arc::new(StructType::new_unchecked([StructField::not_null(
            "s",
            DataType::STRING,
        )]));
        let result = PrefixSum::try_new(input.as_ref(), column_name!("s"), "off");
        assert_result_error_with_message(result, "must be LONG");
    }

    #[test]
    fn prefix_sum_rejects_missing_input_column() {
        let input = schema(&[("n", true)]);
        let result = PrefixSum::try_new(input.as_ref(), column_name!("missing"), "off");
        assert_result_error_with_message(result, "missing");
    }

    #[test]
    fn prefix_sum_rejects_duplicate_output_name() {
        let input = schema(&[("n", true)]);
        let result = PrefixSum::try_new(input.as_ref(), column_name!("n"), "n");
        assert_result_error_with_message(result, "Duplicate field name");
    }

    #[test]
    fn inner_join_schema_keeps_probe_then_build_fields() {
        let probe = schema! {
            not_null "add": (schema! { not_null "path": STRING, nullable "size": LONG }),
        };
        let build = schema! { nullable "file": STRING, nullable "dv": STRING };

        let join = InnerJoin::try_new(
            &probe,
            &build,
            [column_name!("add.path")],
            [column_name!("file")],
        )
        .unwrap();

        let expected = schema! {
            not_null "add": (schema! { not_null "path": STRING, nullable "size": LONG }),
            nullable "file": STRING,
            nullable "dv": STRING,
        };
        assert_eq!(*join.schema, expected);
    }

    #[test]
    fn inner_join_rejects_field_names_that_differ_only_in_case() {
        let probe = schema! { not_null "path": STRING };
        let build = schema! { not_null "PATH": STRING };
        let result = InnerJoin::try_new(
            &probe,
            &build,
            [column_name!("path")],
            [column_name!("PATH")],
        );
        assert_result_error_with_message(result, "Duplicate field name");
    }
}
