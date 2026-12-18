//! # Delta Kernel
//!
//! Delta-kernel-rs is an experimental [Delta](https://github.com/delta-io/delta/) implementation
//! focused on interoperability with a wide range of query engines. It supports table reads, table
//! creation, appends, file removals, deletion-vector updates, and limited schema evolution. This
//! library defines the traits that connectors implement to provide I/O and expression evaluation.
//! The [`delta_kernel_default_engine`](https://docs.rs/delta_kernel_default_engine) crate provides
//! a ready-to-use implementation based on Arrow, `object_store`, and Tokio.
//!
//! The [Delta Kernel user guide](https://docs.delta.io/kernel/rust/) explains end-to-end connector
//! workflows. This crate's rustdoc is the source of truth for exact API contracts.
//!
//! A full `rust` example for reading table data using the default engine can be found in the
//! [read-table-single-threaded] example (and for a more complex multi-threaded reader see the
//! [read-table-multi-threaded] example). An example for reading the table changes for a table
//! using the default engine can be found in the [read-table-changes] example. The [write-table]
//! example demonstrates how to write data to a Delta table using the default engine.
//!
//! [read-table-single-threaded]:
//! https://github.com/delta-io/delta-kernel-rs/tree/main/kernel/examples/read-table-single-threaded
//! [read-table-multi-threaded]:
//! https://github.com/delta-io/delta-kernel-rs/tree/main/kernel/examples/read-table-multi-threaded
//! [read-table-changes]:
//! https://github.com/delta-io/delta-kernel-rs/tree/main/kernel/examples/read-table-changes
//! [write-table]:
//! https://github.com/delta-io/delta-kernel-rs/tree/main/kernel/examples/write-table
//!
//! # Engine trait
//!
//! The [`Engine`] trait allows connectors to bring their own implementation of functionality such
//! as reading and writing Parquet and JSON files, listing files in storage, and evaluating
//! expressions. It exposes handler traits for each capability.
//! When adding cloud-storage functionality to an engine, such as writing JSON files, make sure to
//! test it against S3, Azure, and GCS.
//!
//! ## Expression handling
//!
//! [`EvaluationHandler`] creates an [`ExpressionEvaluator`] for an [`Expression`] or a
//! [`PredicateEvaluator`] for a [`Predicate`]. Each evaluator can process multiple data batches.
//!
//! ## File system interactions
//!
//! Delta Kernel needs to perform some basic operations against file systems like listing and
//! reading files. These interactions are encapsulated in the [`StorageHandler`] trait.
//! Implementers must take care that all assumptions on the behavior of the functions - like sorted
//! results - are respected.
//!
//! ## Reading log and data files
//!
//! Delta Kernel requires the capability to read and write JSON and Parquet files, exposed via the
//! [`JsonHandler`] and [`ParquetHandler`] respectively. Their read methods receive the context
//! needed to execute the operation.

#![cfg_attr(all(doc, NIGHTLY_CHANNEL), feature(doc_cfg))]
#![warn(
    unreachable_pub,
    trivial_numeric_casts,
    unused_extern_crates,
    rust_2018_idioms,
    rust_2021_compatibility,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic
)]
// we re-allow panics in tests
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

/// This `extern crate` declaration allows the macro to reliably refer to
/// `delta_kernel::schema::DataType` no matter which crate invokes it. Without that, `delta_kernel`
/// cannot invoke the macro because `delta_kernel` is an unknown crate identifier (you have to use
/// `crate` instead). We could make the macro use `crate::schema::DataType` instead, but then the
/// macro is useless outside the `delta_kernel` crate.
// TODO: when running `cargo package -p delta_kernel` this gives 'unused' warning - #1095
#[allow(unused_extern_crates)]
extern crate self as delta_kernel;

use std::any::Any;
use std::cmp::Ordering;
use std::fs::DirEntry;
use std::ops::Range;
use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use url::Url;

use self::expressions::StructData;
use self::schema::{ColumnNamesAndTypes, DataType, SchemaRef, ToSchema};

mod action_reconciliation;
pub mod actions;
#[cfg(feature = "adaptive-metadata-in-dev")]
mod amt_path_util;
pub mod cancellation;
pub mod checkpoint;
pub mod commit_range;
pub mod committer;
#[cfg(feature = "adaptive-metadata-in-dev")]
mod content_tree;
#[cfg(feature = "internal-api")]
pub mod crc;
#[cfg(not(feature = "internal-api"))]
pub(crate) mod crc;
pub mod engine_data;
pub mod error;
pub mod expressions;
pub mod file_namer;
mod file_uri;
pub mod incremental_scan;
mod log_compaction;
mod log_file;
mod log_path;
pub mod metrics;
pub(crate) mod mumbling;
pub mod partition;
pub(crate) mod path_encoding;
#[cfg(feature = "declarative-plans")]
pub mod plans;
pub mod scan;
pub mod schema;
pub mod snapshot;
pub mod struct_patch;
pub mod table_changes;
pub mod table_configuration;
pub mod table_features;
pub mod table_properties;
mod table_root;
pub mod transaction;
pub mod transforms;
pub(crate) mod uri_reference;
mod winning_commits;

pub use crc::{FileSizeHistogram, FileStats};
pub use log_file::{LogFile, LogFileKind, LogFileSet};
pub use log_path::LogPath;
pub use row_tracking::ROW_TRACKING_INITIAL_HIGH_WATER_MARK;
pub use table_root::TableRoot;
pub use winning_commits::{WinningCommit, WinningCommits};

// Public under test-utils so integration tests can call get_high_water_mark via snapshot.
#[cfg(feature = "test-utils")]
pub mod row_tracking;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod row_tracking;

pub(crate) mod clustering;

mod arrow_compat;
#[cfg(any(feature = "arrow-59", feature = "arrow-60"))]
pub use arrow_compat::*;

#[cfg(feature = "internal-api")]
pub mod column_trie;
#[cfg(not(feature = "internal-api"))]
pub(crate) mod column_trie;
pub mod kernel_predicates;
#[cfg(test)]
pub(crate) mod unit_test_utils;
#[cfg(feature = "internal-api")]
pub mod utils;
#[cfg(not(feature = "internal-api"))]
pub(crate) mod utils;

#[cfg(feature = "internal-api")]
pub use utils::{CollectInto, FoldWithOption, try_parse_uri};

// for the below modules, we cannot introduce a macro to clean this up. rustfmt doesn't follow into
// macros, and so will not format the files associated with these modules if we get too clever. see:
// https://github.com/rust-lang/rustfmt/issues/3253

#[cfg(feature = "internal-api")]
pub mod path;
#[cfg(not(feature = "internal-api"))]
pub(crate) mod path;

#[cfg(feature = "internal-api")]
pub mod log_replay;
#[cfg(not(feature = "internal-api"))]
pub(crate) mod log_replay;

#[cfg(feature = "internal-api")]
pub mod log_segment;
#[cfg(not(feature = "internal-api"))]
pub(crate) mod log_segment;

#[cfg(feature = "internal-api")]
pub mod last_checkpoint_hint;
#[cfg(not(feature = "internal-api"))]
pub(crate) mod last_checkpoint_hint;

#[cfg(feature = "internal-api")]
pub mod log_segment_files;
#[cfg(not(feature = "internal-api"))]
pub(crate) mod log_segment_files;

pub mod history_manager;

pub use action_reconciliation::{ActionReconciliationIterator, ActionReconciliationIteratorState};
use cancellation::{CancellableIterator, check_cancelled};
pub use cancellation::{CancellationToken, CancellationTokenRef, CancelledFuture};
pub use delta_kernel_derive;
pub use engine_data::{
    EngineData, FilteredEngineData, FilteredRowVisitor, GetData, RowIndexIterator, RowVisitor,
};
pub use error::{
    BoxedError, DeltaError, DeltaErrorCondition, DeltaErrorParameter, Error, KernelError,
    KernelResult, KernelResultIterator, Result, ResultIterator,
};
use expressions::Scalar;
pub use expressions::{Expression, ExpressionRef, Predicate, PredicateRef};
pub use file_uri::{ReferencedFilePath, resolve_file_uri};
pub use log_compaction::{LogCompactionWriter, should_compact};
#[cfg(feature = "declarative-plans")]
pub use plans::{IoOperation, Operation, PlanBuilder, PlanExecutor, PlanExecutorExt, PlanResult};
use schema::StructField;
pub use snapshot::{Snapshot, SnapshotReader, SnapshotRef};

// `test-utils` exposes the test engines without requiring Arrow or declarative plans.
#[cfg(any(
    feature = "default-engine-base",
    feature = "arrow-conversion",
    feature = "declarative-plans",
    feature = "test-utils"
))]
pub mod engine;

#[cfg(not(any(
    feature = "default-engine-base",
    feature = "arrow-conversion",
    feature = "declarative-plans",
    feature = "test-utils"
)))]
pub(crate) mod engine;

/// Delta table version is 8 byte unsigned int
pub type Version = u64;

/// Converts a [`Version`] to `i64`, returning an error if the version exceeds `i64::MAX`.
pub(crate) fn version_as_i64(version: Version) -> KernelResult<i64> {
    version
        .try_into()
        .map_err(|_| KernelError::generic(format!("Delta log version {version} exceeds i64::MAX")))
}

pub type FileSize = u64;
pub type FileIndex = u64;

/// A specification for a range of bytes to read from a file location
pub type FileSlice = (Url, Option<Range<FileIndex>>);

/// Data read from a Delta table file and the corresponding scan file information.
pub type FileDataReadResult = (FileMeta, Box<dyn EngineData>);

/// An iterator of data read from specified files
pub type FileDataReadResultIterator = Box<dyn KernelResultIterator<Box<dyn EngineData>>>;

/// The metadata that describes an object.
///
/// Struct and scalar conversions validate the URL and reject negative file sizes.
/// Their schema has non-null `location` (string), `size` (long), and `lastModified` (long) fields.
/// File-write results use `last_modified`; rename it to `lastModified` before typed decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMeta {
    /// The fully qualified path to the object
    pub location: Url,
    /// The last modified time as milliseconds since unix epoch
    pub last_modified: i64,
    /// The size in bytes of the object
    pub size: FileSize,
}

impl Ord for FileMeta {
    fn cmp(&self, other: &Self) -> Ordering {
        self.location.cmp(&other.location)
    }
}

impl PartialOrd for FileMeta {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl TryFrom<DirEntry> for FileMeta {
    type Error = KernelError;

    fn try_from(ent: DirEntry) -> KernelResult<FileMeta> {
        let metadata = ent.metadata()?;
        let last_modified = metadata
            .modified()?
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_err(|_| {
                KernelError::generic("Failed to convert file timestamp to milliseconds")
            })?;
        let location = Url::from_file_path(ent.path())
            .map_err(|_| KernelError::generic(format!("Invalid path: {:?}", ent.path())))?;
        let last_modified = last_modified.as_millis().try_into().map_err(|_| {
            KernelError::generic(format!(
                "Failed to convert file modification time {:?} into i64",
                last_modified.as_millis()
            ))
        })?;
        Ok(FileMeta {
            location,
            last_modified,
            size: metadata.len(),
        })
    }
}

impl FileMeta {
    /// Create a new instance of `FileMeta`
    pub fn new(location: Url, last_modified: i64, size: u64) -> Self {
        Self {
            location,
            last_modified,
            size,
        }
    }

    /// Casts `size` to `i64`. Errors if `size` exceeds `i64::MAX`.
    pub(crate) fn size_as_i64(&self) -> KernelResult<i64> {
        i64::try_from(self.size)
            .map_err(|_| KernelError::generic(format!("file size {} exceeds i64::MAX", self.size)))
    }
}

impl ToSchema for FileMeta {
    fn schema_ref() -> &'static SchemaRef {
        FileMetaRaw::schema_ref()
    }

    fn leaf_columns() -> &'static ColumnNamesAndTypes {
        FileMetaRaw::leaf_columns()
    }
}

impl TryFrom<StructData> for FileMeta {
    type Error = KernelError;

    fn try_from(value: StructData) -> KernelResult<Self> {
        let raw = FileMetaRaw::try_from(value)?;
        let location = Url::parse(&raw.location).map_err(|err| {
            KernelError::internal_error(format!("Invalid written file URL: {err}"))
        })?;
        let size = u64::try_from(raw.size)
            .map_err(|_| KernelError::internal_error("Write returned negative file size"))?;
        Ok(Self::new(location, raw.last_modified, size))
    }
}

impl TryFrom<Scalar> for FileMeta {
    type Error = KernelError;

    fn try_from(value: Scalar) -> KernelResult<Self> {
        StructData::try_from(value)?.try_into()
    }
}

/// Raw file metadata decoded from declarative plan results.
#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
pub(crate) struct FileMetaRaw {
    pub(crate) location: String,
    pub(crate) size: i64,
    pub(crate) last_modified: i64,
}

/// Extension trait that makes it easier to work with traits objects that implement [`Any`],
/// implemented automatically for any type that satisfies `Any`, `Send`, and `Sync`. In particular,
/// given some `trait T: Any + Send + Sync`, it allows upcasting `T` to `dyn Any + Send + Sync`,
/// which in turn allows downcasting the result to a concrete type.
///
/// For example, the following code will compile:
///
/// ```
/// # use delta_kernel::AsAny;
/// # use std::any::Any;
/// # use std::sync::Arc;
/// trait Foo : AsAny {}
/// struct Bar;
/// impl Foo for Bar {}
///
/// let f: Arc<dyn Foo> = Arc::new(Bar);
/// let a: Arc<dyn Any + Send + Sync> = f.as_any();
/// let b: Arc<Bar> = a.downcast().unwrap();
/// ```
///
/// In contrast, very similar code that relies only on `Any` would fail to compile:
///
/// ```fail_compile
/// # use std::any::Any;
/// # use std::sync::Arc;
/// trait Foo: Any + Send + Sync {}
///
/// struct Bar;
/// impl Foo for Bar {}
///
/// let f: Arc<dyn Foo> = Arc::new(Bar);
/// let b: Arc<Bar> = f.downcast().unwrap(); // `Arc::downcast` method not found
/// ```
///
/// As would this:
///
/// ```fail_compile
/// # use std::any::Any;
/// # use std::sync::Arc;
/// trait Foo: Any + Send + Sync {}
///
/// struct Bar;
/// impl Foo for Bar {}
///
/// let f: Arc<dyn Foo> = Arc::new(Bar);
/// let a: Arc<dyn Any + Send + Sync> = f; // trait upcasting coercion is not stable rust
/// let f: Arc<Bar> = a.downcast().unwrap();
/// ```
///
/// NOTE: `AsAny` inherits the `Send + Sync` constraint from [`Arc::downcast`].
pub trait AsAny: Any + Send + Sync {
    /// Obtains a `dyn Any` reference to the object:
    ///
    /// ```
    /// # use delta_kernel::AsAny;
    /// # use std::any::Any;
    /// # use std::sync::Arc;
    /// trait Foo : AsAny {}
    /// struct Bar;
    /// impl Foo for Bar {}
    ///
    /// let f: &dyn Foo = &Bar;
    /// let a: &dyn Any = f.any_ref();
    /// let b: &Bar = a.downcast_ref().unwrap();
    /// ```
    ///
    /// When downcasting from behind an `Arc<dyn Trait>`, borrow the trait object first
    /// (`arc.as_ref().any_ref()`): `Arc<dyn Trait>` is itself `Sized + Any`, so calling `any_ref()`
    /// directly on the `Arc` downcasts the *`Arc`*, not the value inside it. The owning [`as_any`]
    /// has no such hazard -- its `Arc<Self>` receiver binds to the inner value.
    ///
    /// [`as_any`]: AsAny::as_any
    fn any_ref(&self) -> &(dyn Any + Send + Sync);

    /// Obtains an `Arc<dyn Any>` reference to the object:
    ///
    /// ```
    /// # use delta_kernel::AsAny;
    /// # use std::any::Any;
    /// # use std::sync::Arc;
    /// trait Foo : AsAny {}
    /// struct Bar;
    /// impl Foo for Bar {}
    ///
    /// let f: Arc<dyn Foo> = Arc::new(Bar);
    /// let a: Arc<dyn Any + Send + Sync> = f.as_any();
    /// let b: Arc<Bar> = a.downcast().unwrap();
    /// ```
    fn as_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;

    /// Converts the object to `Box<dyn Any>`:
    ///
    /// ```
    /// # use delta_kernel::AsAny;
    /// # use std::any::Any;
    /// # use std::sync::Arc;
    /// trait Foo : AsAny {}
    /// struct Bar;
    /// impl Foo for Bar {}
    ///
    /// let f: Box<dyn Foo> = Box::new(Bar);
    /// let a: Box<dyn Any> = f.into_any();
    /// let b: Box<Bar> = a.downcast().unwrap();
    /// ```
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send + Sync>;

    /// Convenient wrapper for [`std::any::type_name`], since [`Any`] does not provide it and
    /// [`Any::type_id`] is useless as a debugging aid (its `Debug` is just a mess of hex digits).
    fn type_name(&self) -> &'static str;
}

// Blanket implementation for all eligible types
impl<T: Any + Send + Sync> AsAny for T {
    fn any_ref(&self) -> &(dyn Any + Send + Sync) {
        self
    }
    fn as_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send + Sync> {
        self
    }
    fn type_name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }
}

/// Extension trait that facilitates object-safe implementations of `PartialEq`.
pub trait DynPartialEq: AsAny {
    fn dyn_eq(&self, other: &dyn Any) -> bool;
}

// Blanket implementation for all eligible types
impl<T: PartialEq + AsAny> DynPartialEq for T {
    fn dyn_eq(&self, other: &dyn Any) -> bool {
        other.downcast_ref::<T>().is_some_and(|other| self == other)
    }
}

/// Trait for implementing an Expression evaluator.
///
/// It contains one Expression which can be evaluated on multiple ColumnarBatches.
/// Connectors can implement this trait to optimize the evaluation using the
/// connector specific capabilities.
pub trait ExpressionEvaluator: AsAny {
    /// Evaluates the expression on `batch`.
    ///
    /// Produces one value for each input row using the evaluator's output type. If the output is a
    /// struct, its fields become output columns. A NULL struct row produces NULL in every output
    /// column without changing the row count.
    ///
    /// # Errors
    ///
    /// Returns an error if evaluation fails, including when a NULL struct row would put NULL in a
    /// non-nullable output column.
    fn evaluate(&self, batch: &dyn EngineData) -> KernelResult<Box<dyn EngineData>>;
}

/// Trait for implementing a Predicate evaluator.
///
/// It contains one Predicate which can be evaluated on multiple ColumnarBatches.
/// Connectors can implement this trait to optimize the evaluation using the
/// connector specific capabilities.
pub trait PredicateEvaluator: AsAny {
    /// Evaluate the predicate on a given EngineData.
    ///
    /// Produces one boolean value for each row of the input.
    fn evaluate(&self, batch: &dyn EngineData) -> KernelResult<Box<dyn EngineData>>;
}

/// Provides expression evaluation capability to Delta Kernel.
///
/// Delta Kernel can use this handler to evaluate a predicate on partition filters,
/// fill up partition column values, and any computation on data using Expressions.
pub trait EvaluationHandler: AsAny {
    /// Create an [`ExpressionEvaluator`] that can evaluate the given [`Expression`]
    /// on columnar batches with the given [`Schema`] to produce data of [`DataType`].
    ///
    /// If the provided output type is a struct, its fields describe the columns of output produced
    /// by the evaluator. Otherwise, the output schema is a single column named "output" of the
    /// specified `output_type`. Output field names and nullability are updated to match
    /// `output_type` (non-nullable columns can be made nullable). Incompatible types or a different
    /// number of columns produce an error.
    ///
    /// The Arrow-based evaluator casts compatible leaf types to the requested output types. It
    /// uses Arrow's safe casts: reducing timestamp precision truncates toward zero, and values
    /// that cannot be converted (for example, timestamp scaling overflow) become null.
    ///
    /// # Parameters
    ///
    /// - `input_schema`: Schema of the input data.
    /// - `expression`: Expression to evaluate.
    /// - `output_type`: Expected result data type.
    ///
    /// [`Schema`]: crate::schema::StructType
    /// [`DataType`]: crate::schema::DataType
    fn new_expression_evaluator(
        &self,
        input_schema: SchemaRef,
        expression: ExpressionRef,
        output_type: DataType,
    ) -> KernelResult<Arc<dyn ExpressionEvaluator>>;

    /// Create a [`PredicateEvaluator`] that can evaluate the given [`Predicate`] on columnar
    /// batches with the given [`Schema`] to produce a column of boolean results.
    ///
    /// The output schema is a single nullable boolean column named "output".
    ///
    /// # Parameters
    ///
    /// - `input_schema`: Schema of the input data.
    /// - `predicate`: Predicate to evaluate.
    ///
    /// [`Schema`]: crate::schema::StructType
    fn new_predicate_evaluator(
        &self,
        input_schema: SchemaRef,
        predicate: PredicateRef,
    ) -> KernelResult<Arc<dyn PredicateEvaluator>>;

    /// Create a multi-row [`EngineData`] by applying the given schema to multiple rows of values.
    ///
    /// Each element in `rows` represents one row of data, where each row contains one scalar per
    /// top-level field in the `schema`.
    ///
    /// # Errors
    ///
    /// Returns an error if any row has a number of scalars that does not match the number of
    /// top-level fields in `schema`, or if any scalar value cannot be appended to its corresponding
    /// field's builder (e.g. due to a type mismatch).
    ///
    /// # Example
    ///
    /// For a schema with fields `[add: Struct, remove: Struct]`, each row should contain exactly 2
    /// scalars: one for the `add` field and one for the `remove` field.
    fn create_many(
        &self,
        schema: SchemaRef,
        rows: Vec<Vec<Scalar>>,
    ) -> KernelResult<Box<dyn EngineData>>;
}

/// Creates one row containing a single scalar value.
///
/// `schema` must contain exactly one top-level field whose type matches `value`.
pub(crate) fn create_row(
    engine: &dyn Engine,
    schema: SchemaRef,
    value: impl Into<Scalar>,
) -> KernelResult<Box<dyn EngineData>> {
    let value = value.into();
    engine
        .evaluation_handler()
        .create_many(schema, vec![vec![value]])
}

/// Provides file system related functionalities to Delta Kernel.
///
/// Delta Kernel uses this handler whenever it needs to access the underlying
/// file system where the Delta table is present. Connector implementation of
/// this trait can hide filesystem specific details from Delta Kernel.
pub trait StorageHandler: AsAny {
    /// Recursively list files whose full path is lexicographically greater than (UTF-8 sorting)
    /// the given `path`, restricted to descendants of `path`'s parent directory. The result must
    /// be sorted by the full path (UTF-8 byte order).
    ///
    /// The listing is **recursive**: files in nested subdirectories are included, not just files
    /// directly under the parent. For example, listing from `dir/0001.json` may return
    /// `dir/0002.json`, `dir/sub/0003.json`, and `dir/sub/nested/0004.json`, all interleaved
    /// in lexicographic order.
    ///
    /// The parent directory is derived from `path`:
    /// - If `path` is directory-like (ends with `/`), the parent is `path` itself and the result
    ///   contains all files at or below that directory.
    /// - Otherwise, the parent is the directory containing `path`, and only files (at any depth
    ///   under that parent) whose full path sorts strictly greater than `path` are returned.
    ///
    /// When `end` is present, every yielded location must sort strictly before it by
    /// percent-decoded URL path (UTF-8 byte order). That is the same space engines use for the
    /// listing offset derived from `path`, so a bound built with `Url::join` still matches listed
    /// locations even when the caller's URL percent-encodes unreserved characters. Stream errors
    /// are preserved and are not a stop signal.
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>>;

    /// Cancellation-aware variant of [`list_from`].
    ///
    /// Implementations must follow the [Engine operation cancellation contract]. The provided
    /// implementation checks before delegating to [`list_from`] and before each pull of the
    /// returned iterator. It cannot interrupt I/O initiated inside [`list_from`].
    ///
    /// [`list_from`]: Self::list_from
    /// [Engine operation cancellation contract]: crate::cancellation#engine-operation-contract
    fn list_from_with_cancellation(
        &self,
        path: &Url,
        end: Option<&Url>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        check_cancelled(cancellation_token.as_ref())?;
        let iter = self.list_from(path, end)?;
        Ok(Box::new(CancellableIterator::new(iter, cancellation_token)))
    }

    /// Read data specified by the start and end offset from the file.
    ///
    /// If a file does not exist, its result must be an `Err` with [`KernelError::FileNotFound`].
    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>>;

    /// Cancellation-aware variant of [`read_files`].
    ///
    /// Implementations must follow the [Engine operation cancellation contract]. The provided
    /// implementation checks before delegating to [`read_files`] and before each pull of the
    /// returned iterator. It cannot interrupt I/O initiated inside [`read_files`].
    ///
    /// [`read_files`]: Self::read_files
    /// [Engine operation cancellation contract]: crate::cancellation#engine-operation-contract
    fn read_files_with_cancellation(
        &self,
        files: Vec<FileSlice>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        check_cancelled(cancellation_token.as_ref())?;
        let iter = self.read_files(files)?;
        Ok(Box::new(CancellableIterator::new(iter, cancellation_token)))
    }

    /// Reads one complete file or byte range.
    ///
    /// If the file does not exist, this must fail with [`KernelError::FileNotFound`].
    ///
    /// The default implementation delegates to [`read_files`](Self::read_files). It fails unless
    /// that call yields exactly one result.
    fn read_small_file(&self, file: FileSlice) -> KernelResult<Bytes> {
        let mut reads = self.read_files(vec![file])?.fuse();
        let Some(data) = reads.next().transpose()? else {
            return Err(KernelError::internal_error(
                "single-file read returned no result",
            ));
        };
        if reads.next().is_some() {
            return Err(KernelError::internal_error(
                "single-file read returned more than one result",
            ));
        }
        Ok(data)
    }

    /// Cancellation-aware variant of [`read_small_file`].
    ///
    /// Implementations must follow the [Engine operation cancellation contract]. The provided
    /// implementation checks before delegating to [`read_small_file`] but cannot interrupt the read
    /// after it starts.
    ///
    /// [`read_small_file`]: Self::read_small_file
    /// [Engine operation cancellation contract]: crate::cancellation#engine-operation-contract
    fn read_small_file_with_cancellation(
        &self,
        file: FileSlice,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Bytes> {
        check_cancelled(cancellation_token.as_ref())?;
        self.read_small_file(file)
    }

    /// Copy a file atomically from source to destination. If the destination file already exists,
    /// it must return Err(KernelError::FileAlreadyExists).
    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()>;

    /// Write data to the specified path.
    ///
    /// If `overwrite` is false and the file already exists, this must return
    /// `Err(KernelError::FileAlreadyExists)`.
    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()>;

    /// Perform a HEAD request for the given file at a Url, returning the file metadata.
    ///
    /// If the file does not exist, this must return an `Err` with [`KernelError::FileNotFound`].
    fn head(&self, path: &Url) -> KernelResult<FileMeta>;

    /// Checks a reference that table content makes to another object, before kernel opens it or
    /// returns its resolved location.
    ///
    /// A table's log is untrusted input: its data-file, deletion-vector, and sidecar paths may
    /// name objects outside the table. Kernel calls this hook on the [`Engine`]'s storage handler,
    /// whichever handler then reads the object, with the reference's `kind`, the `raw` text the
    /// log (or a connector-supplied hint) recorded, and the URL kernel `resolved` it to. An engine
    /// that confines what a table may read returns an error to refuse the reference, and kernel
    /// fails the operation with that error. The raw text lets the engine apply rules that the
    /// resolved URL no longer shows, such as a `..` segment that URL normalization removed.
    ///
    /// The provided implementation accepts every reference.
    fn check_reference(&self, kind: ReferenceKind, raw: &str, resolved: &Url) -> KernelResult<()> {
        let _ = (kind, raw, resolved);
        Ok(())
    }

    /// Delete the file at the given path.
    ///
    /// This operation is idempotent: deleting a path that does not exist should return `Ok(())`.
    /// For any other error, this must propagate the corresponding error.
    fn delete(&self, path: &Url) -> KernelResult<()>;
}

/// Whether a listing item should be yielded given an exclusive URL upper bound.
///
/// Errors are never a stop signal. When `end` is `Some`, an `Ok` item is kept only if its
/// percent-decoded path sorts strictly before `end`'s. This helper percent-decodes both paths
/// itself; pass URLs as produced by listing or `Url::join`, not pre-decoded strings.
///
/// Engines that list and then filter can use this as the `take_while` / `filter` predicate when
/// implementing [`StorageHandler::list_from`]. `take_while` is valid only when the stream is
/// already sorted in that same decoded-path order.
pub fn keep_listing(item: &KernelResult<FileMeta>, end: Option<&Url>) -> bool {
    match item {
        Ok(meta) => end.is_none_or(|end| {
            path_encoding::uri_decode_path(meta.location.path())
                .zip(path_encoding::uri_decode_path(end.path()))
                .is_none_or(|(location, end)| location.as_ref() < end.as_ref())
        }),
        Err(_) => true,
    }
}

#[cfg(test)]
mod keep_listing_tests {
    use super::*;

    fn meta(url: &str) -> FileMeta {
        FileMeta::new(Url::parse(url).unwrap(), 0, 0)
    }

    #[test]
    fn keeps_errors_and_unbounded_listings() {
        let err = Err(KernelError::generic("boom"));
        assert!(keep_listing(&err, None));
        assert!(keep_listing(
            &err,
            Some(&Url::parse("s3://bucket/table/_delta_log/:").unwrap())
        ));
        assert!(keep_listing(
            &Ok(meta("s3://bucket/table/_delta_log/1.json")),
            None
        ));
    }

    #[test]
    fn compares_percent_decoded_paths() {
        let end = Url::parse("s3://bucket/t%61ble/_delta_log/:").unwrap();
        // Listed locations rebuild the object key with path_segments_mut, so unreserved escapes
        // become literal characters while the caller-built bound may still contain %61.
        assert!(keep_listing(
            &Ok(meta(
                "s3://bucket/table/_delta_log/00000000000000000000.json"
            )),
            Some(&end)
        ));
        assert!(!keep_listing(
            &Ok(meta("s3://bucket/table/_delta_log/_staged_commits/x.json")),
            Some(&end)
        ));
        assert!(!keep_listing(
            &Ok(meta("s3://bucket/table/_delta_log/:")),
            Some(&end)
        ));
    }

    #[test]
    fn compares_unicode_by_decoded_utf8_order() {
        // Native/object-store order is z then é. URL-string order puts %C3%A9 before m and z.
        let end_m = Url::parse("s3://bucket/dir/m").unwrap();
        assert!(!keep_listing(
            &Ok(meta("s3://bucket/dir/z.json")),
            Some(&end_m)
        ));
        assert!(!keep_listing(
            &Ok(meta("s3://bucket/dir/%C3%A9.json")),
            Some(&end_m)
        ));

        let end_tilde = Url::parse("s3://bucket/dir/~").unwrap();
        assert!(keep_listing(
            &Ok(meta("s3://bucket/dir/z.json")),
            Some(&end_tilde)
        ));
        assert!(!keep_listing(
            &Ok(meta("s3://bucket/dir/%C3%A9.json")),
            Some(&end_tilde)
        ));
    }
}

/// Provides JSON handling functionality to Delta Kernel.
///
/// Delta Kernel can use this handler to parse JSON strings into Row or read content from JSON
/// files. Connectors can leverage this trait to provide their best implementation of the JSON
/// parsing capability to Delta Kernel.
pub trait JsonHandler: AsAny {
    /// Parse the given json strings and return the fields requested by output schema as columns in
    /// [`EngineData`]. json_strings MUST be a single column batch of engine data, and the
    /// column type must be string
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>>;

    /// Read and parse the JSON format file at given locations and return the data as EngineData
    /// with the columns requested by physical schema. Note: The [`FileDataReadResultIterator`]
    /// must emit data from files in the order that `files` is given. For example if files ["a",
    /// "b"] is provided, then the engine data iterator must first return all the engine data
    /// from file "a", _then_ all the engine data from file "b". Moreover, for a given file, all
    /// of its [`EngineData`] and constituent rows must be in order that they occur in the file.
    /// Consider a file with rows (1, 2, 3). The following are legal iterator batches:
    ///    iter: [EngineData(1, 2), EngineData(3)]
    ///    iter: [EngineData(1), EngineData(2, 3)]
    ///    iter: [EngineData(1, 2, 3)]
    /// The following are illegal batches:
    ///    iter: [EngineData(3), EngineData(1, 2)]
    ///    iter: [EngineData(1), EngineData(3, 2)]
    ///    iter: [EngineData(2, 1, 3)]
    ///
    /// Additionally, engines may not merge engine data across file boundaries.
    ///
    /// # Parameters
    ///
    /// - `files` - File metadata for files to be read.
    /// - `physical_schema` - Select list of columns to read from the JSON file.
    /// - `predicate` - Optional conservative push-down predicate. Implementations may ignore it. If
    ///   applied, a file or row may be omitted only when the predicate cannot evaluate to true for
    ///   any row in that unit. CAST conversion, failure, and NULL semantics must match final
    ///   filtering over exact row values. Unsupported or missing references remain unknown without
    ///   failing the read, including references synthesized as NULL columns during schema
    ///   reconciliation. Returned data is not guaranteed to satisfy the predicate.
    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator>;

    /// Cancellation-aware variant of [`read_json_files`].
    ///
    /// Implementations must follow the [Engine operation cancellation contract]. The provided
    /// implementation checks before delegating to [`read_json_files`] and before each pull of the
    /// returned iterator. It cannot interrupt I/O initiated inside [`read_json_files`].
    ///
    /// [`read_json_files`]: Self::read_json_files
    /// [Engine operation cancellation contract]: crate::cancellation#engine-operation-contract
    fn read_json_files_with_cancellation(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        check_cancelled(cancellation_token.as_ref())?;
        let iter = self.read_json_files(files, physical_schema, predicate)?;
        Ok(Box::new(CancellableIterator::new(iter, cancellation_token)))
    }

    /// Read and parse Delta log JSON files, some of whose sizes may be unknown.
    ///
    /// This has the ordering and batching contract of [`read_json_files`]. Kernel reads log JSON
    /// that a connector named without listing (a commit found by name, for example) through this
    /// method, so that a file of unknown size never reaches an engine as a [`FileMeta`].
    ///
    /// The provided implementation passes the files to [`read_json_files`] when every size is
    /// known, and otherwise fails with [`KernelError::Unsupported`] naming the first file of
    /// unknown size. An engine that can read a file without knowing its length overrides it.
    ///
    /// [`read_json_files`]: Self::read_json_files
    fn read_json_log_files(
        &self,
        files: &[LogFile],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        let files: Vec<FileMeta> = files
            .iter()
            .map(|file| {
                file.to_file_meta().ok_or_else(|| {
                    KernelError::unsupported(format!(
                        "this engine cannot read log file {} of unknown size",
                        file.location()
                    ))
                })
            })
            .collect::<KernelResult<_>>()?;
        self.read_json_files(&files, physical_schema, predicate)
    }

    /// Atomically (!) write a single JSON file. Each selected row of the input data must be
    /// written as a new JSON object appended to the file; rows not selected by a batch's
    /// selection vector (see [`FilteredEngineData`]) must not be written.
    /// [`FilteredEngineData::apply_selection_vector`] produces the selected-rows view for
    /// implementations that do not filter during serialization. This write must:
    /// (1) serialize the selected rows to newline-delimited json (each row is a json object
    ///     literal)
    /// (2) write the data to storage atomically (i.e. if the file already exists, fail unless the
    ///     overwrite flag is set)
    ///
    /// For example, the JSON data should be written as { "column1": "val1", "column2": "val2", .. }
    /// with each row on a new line.
    ///
    /// NOTE: Null columns should not be written to the JSON file. For example, if a row has columns
    /// ["a", "b"] and the value of "b" is null, the JSON object should be written as
    /// { "a": "..." }. Note that including nulls is technically valid JSON, but would bloat the
    /// log, therefore we recommend omitting them.
    ///
    /// # Parameters
    ///
    /// - `path` - URL specifying the location to write the JSON file
    /// - `data` - Iterator of [`FilteredEngineData`] to write to the JSON file
    /// - `overwrite` - If true, overwrite the file if it exists. If false, the call must fail if
    ///   the file exists.
    ///
    /// # Returns
    ///
    /// The exact number of serialized bytes written to the file.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::FileAlreadyExists`] when `overwrite` is false and the destination
    /// exists, or another error when serialization or storage fails.
    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<FileSize>;
}

/// Reserved field IDs for metadata columns in Delta tables.
///
/// These field IDs are reserved and should not be used for regular table columns.
/// They are used to provide file-level metadata as virtual columns during reads.
pub mod reserved_field_ids {
    /// Reserved field ID for the file name metadata column (`_file`).
    /// This column provides the name of the Parquet file that contains each row.
    pub const FILE_NAME: i64 = 2147483646;
}

/// Metadata from a Parquet file footer.
///
/// This struct contains metadata extracted from a Parquet file's footer, including the schema.
/// It is designed to be extensible for future additions such as row group statistics.
#[derive(Debug, Clone)]
pub struct ParquetFooter {
    /// The schema of the Parquet file, converted to Delta Kernel's schema format.
    pub schema: SchemaRef,
}

/// Provides Parquet file related functionalities to Delta Kernel.
///
/// Connectors can leverage this trait to provide their own custom
/// implementation of Parquet data file functionalities to Delta Kernel.
pub trait ParquetHandler: AsAny {
    /// Read and parse the Parquet file at given locations and return the data as EngineData with
    /// the columns requested by physical schema. The ParquetHandler _must_ return exactly the
    /// columns specified in `physical_schema`, and they _must_ be in schema order.
    ///
    /// # Resolving Parquet schema to the physical schema
    ///
    /// When reading the Parquet file, the columns are resolved from the Parquet schema to the
    /// kernel's `physical_schema`. To do so, the parquet reader must match each Parquet column
    /// to a [`StructField`] in the `physical_schema`. All columns in the returned `EngineData`
    /// must be in the same order as specified in `physical_schema`.
    ///
    /// Parquet columns are matched to `physical_schema` [`StructField`]s using the following rules:
    /// 1. **Field ID**: If a [`StructField`] in `physical_schema` contains a field ID (specified in
    ///    [`ColumnMetadataKey::ParquetFieldId`] metadata), use the ID to match the Parquet column's
    ///    field id
    /// 2. **Field Name**: If no field ID is present in the `physical_schema`'s [`StructField`] or
    ///    no matching parquet field ID is found, fall back to matching by column name
    ///
    /// # Type coercion
    ///
    /// When `physical_schema` requests a type different from the matched Parquet column, the reader
    /// must coerce it to the requested type when the conversion is allowed by the [Delta protocol
    /// type widening rules]. Examples include `INTEGER` -> `LONG`, `FLOAT` -> `DOUBLE`, and `DATE`
    /// -> `TIMESTAMP_NTZ`. See the protocol for the complete list.
    ///
    /// Kernel additionally requires readers to support `INT32` -> `DATE` and `INT64` ->
    /// `TIMESTAMP` / `TIMESTAMP_NTZ` conversions for checkpoint `stats_parsed` and
    /// `partitionValues_parsed` fields.
    ///
    /// Timestamp columns MUST be normalized to the protocol specified microsecond precision: a
    /// `TIMESTAMP(MILLIS)` (or any other non-microsecond unit) column read into a `TIMESTAMP` /
    /// `TIMESTAMP_NTZ` field must be rescaled to microseconds (a finer unit such as nanosecond is
    /// truncated). The default engine does this via `arrow::compute::cast`.
    ///
    /// [Delta protocol type widening rules]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#type-widening
    ///
    /// # Metadata Columns
    ///
    /// The ParquetHandler must support virtual metadata columns that provide additional information
    /// about each row. These columns are not stored in the Parquet file but are generated at read
    /// time.
    ///
    /// ## Row Index Column
    ///
    /// When a column in `physical_schema` is marked as a row index metadata column (via
    /// [`StructField::create_metadata_column`] with [`schema::MetadataColumnSpec::RowIndex`]), the
    /// ParquetHandler must populate it with the 0-based row position within the Parquet file:
    ///
    /// - **Column name**: User-specified (commonly `"row_index"` or `"_metadata.row_index"`)
    /// - **Type**: `LONG` (non-nullable)
    /// - **Values**: Sequential integers starting at 0 for each file
    /// - **Use case**: Track row positions for downstream processing, or internally used to compute
    ///   Row IDs
    ///
    /// Example: A file with 5 rows would have row_index values `[0, 1, 2, 3, 4]`.
    ///
    /// ## File Name Column (Reserved Field ID)
    ///
    /// When a column in `physical_schema` has the reserved field ID
    /// [`reserved_field_ids::FILE_NAME`] (2147483646), the ParquetHandler must populate it
    /// with the file path/name:
    ///
    /// - **Column name**: `"_file"`
    /// - **Type**: `STRING` (non-nullable)
    /// - **Field ID**: 2147483646 (reserved)
    /// - **Values**: The file path/URL (e.g., `"s3://bucket/path/file.parquet"`)
    /// - **Use case**: Track which file each row came from in multi-file reads
    ///
    /// Example: All rows from the same file would have the same `_file` value.
    ///
    /// ## Metadata Column Examples
    ///
    /// ```rust,ignore
    /// use delta_kernel::schema::{StructType, StructField, DataType, MetadataColumnSpec};
    ///
    /// // Example 1: Schema with row_index metadata column
    /// let schema_with_row_index = StructType::try_new([
    ///     StructField::nullable("id", DataType::INTEGER),
    ///     StructField::create_metadata_column("row_index", MetadataColumnSpec::RowIndex),
    ///     StructField::nullable("value", DataType::STRING),
    /// ])?;
    ///
    /// // Example 2: Schema with _file metadata column (using reserved field ID)
    /// let schema_with_file_path = StructType::try_new([
    ///     StructField::nullable("id", DataType::INTEGER),
    ///     StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath),
    ///     StructField::nullable("value", DataType::STRING),
    /// ])?;
    /// ```
    ///
    /// ---
    ///
    ///  If no matching Parquet column is found, `NULL` values are returned
    ///  for nullable columns in `physical_schema`. For non-nullable columns, an error is returned.
    ///
    ///
    /// ## Column Matching Examples
    ///
    /// Consider a `physical_schema` with the following fields:
    /// - Column 0:  `"i_logical"` (integer, non-null) with field ID 1 (via
    ///   [`ColumnMetadataKey::ParquetFieldId`])
    /// - Column 1: `"s"` (string, nullable) with no field ID metadata
    /// - Column 2: `"i2"` (integer, nullable) with no field ID metadata
    ///
    /// [`ColumnMetadataKey::ParquetFieldId`]: crate::schema::ColumnMetadataKey::ParquetFieldId
    ///
    /// And a Parquet file containing these columns:
    /// - Column 0: `"i2"` (integer, nullable) with field ID 3
    /// - Column 1: `"i"` (integer, non-null) with field ID 1
    /// - No `"s"` column present
    ///
    /// The column matching would work as follows:
    /// - `"i_logical"` matches `"i"` by field ID (both have ID 1)
    /// - `"i2"` matches `"i2"` by column name (no field ID to match on)
    /// - `"s"` has no matching Parquet column, so NULL values are returned
    ///
    /// The returned data will contain exactly 3 columns in physical schema order:
    /// `{i_logical: parquet[1], s: NULL.., i2: parquet[0]}`
    ///
    /// # Parameters
    ///
    /// - `files` - File metadata for files to be read.
    /// - `physical_schema` - Select list and order of columns to read from the Parquet file.
    /// - `predicate` - Optional conservative push-down predicate. Implementations may ignore it. A
    ///   file, row group, or row may be omitted only when the predicate cannot evaluate to true for
    ///   any row in that unit. CAST and NULL semantics must agree with the eventual query filter.
    ///   An evaluator using exact row values may apply the CAST directly. Footer min/max may be
    ///   cast only when the cast preserves those bounds; otherwise footer evaluation of the CAST
    ///   must remain unknown and must not fail the read. Other unsupported subexpressions and
    ///   references with no matching physical or generated value must also remain unknown without
    ///   failing the read. A missing reference remains unknown for pruning even if schema
    ///   reconciliation synthesizes a NULL output column. Returned data is not guaranteed to
    ///   satisfy the predicate.
    ///
    /// # Returns
    /// A [`KernelResult`] containing a [`FileDataReadResultIterator`].
    /// Each element of the iterator is a [`KernelResult`] of [`EngineData`]. The [`EngineData`]
    /// contains rows from `files` after any predicate push-down and must match the provided
    /// `physical_schema`.
    ///
    /// Files may be emitted in any order, and batches from different files may be interleaved.
    /// For each file, its [`EngineData`] batches and constituent rows must be emitted in the order
    /// they occur in that file. Consider a file with rows (1, 2, 3). The following are legal
    /// sequences of batches from that file (batches from other files may appear between them):
    ///    iter: [EngineData(1, 2), EngineData(3)]
    ///    iter: [EngineData(1), EngineData(2, 3)]
    ///    iter: [EngineData(1, 2, 3)]
    /// The following are illegal batches:
    ///    iter: [EngineData(3), EngineData(1, 2)]
    ///    iter: [EngineData(1), EngineData(3, 2)]
    ///    iter: [EngineData(2, 1, 3)]
    ///
    /// Engines must not merge engine data across file boundaries. Callers that need to identify
    /// the source file should request the `_file` metadata column using
    /// [`schema::MetadataColumnSpec::FilePath`].
    ///
    /// [`ColumnMetadataKey::ParquetFieldId`]: crate::schema::ColumnMetadataKey
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator>;

    /// Cancellation-aware variant of [`read_parquet_files`].
    ///
    /// Implementations must follow the [Engine operation cancellation contract]. The provided
    /// implementation checks before delegating to [`read_parquet_files`] and before each pull of
    /// the returned iterator. It cannot interrupt I/O initiated inside [`read_parquet_files`].
    ///
    /// [`read_parquet_files`]: Self::read_parquet_files
    /// [Engine operation cancellation contract]: crate::cancellation#engine-operation-contract
    fn read_parquet_files_with_cancellation(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        check_cancelled(cancellation_token.as_ref())?;
        let iter = self.read_parquet_files(files, physical_schema, predicate)?;
        Ok(Box::new(CancellableIterator::new(iter, cancellation_token)))
    }

    /// Write data to a Parquet file at the specified URL.
    ///
    /// This method writes the provided `data` to a Parquet file at the given `url`.
    ///
    /// This will overwrite the file if it already exists. For filesystem-backed
    /// implementations, the parent directories must be created if they do not exist.
    ///
    /// # Parquet field IDs
    ///
    /// The engine must write a Parquet `field_id` correctly when the kernel
    /// [`StructField`] carries a field-id related annotation, including:
    /// - [`ColumnMetadataKey::ColumnMappingId`] / [`ColumnMetadataKey::ParquetFieldId`]
    /// - [`ColumnMetadataKey::ColumnMappingNestedIds`]
    ///
    /// For how to use these keys, refer to the Delta protocol's [Column Mapping] and
    /// [IcebergCompatV2] sections.
    ///
    /// **Non-compliance produces files with incorrect `field_id`s**, which may lead to
    /// read failures when column mapping mode is `id` and to failures when converting
    /// the table to Iceberg.
    ///
    /// # Parameters
    ///
    /// - `url` - The full URL path where the Parquet file should be written (e.g.,
    ///   `s3://bucket/path/file.parquet`).
    /// - `data` - An iterator of engine data to be written to the Parquet file.
    ///
    /// # Returns
    ///
    /// The exact number of bytes written to the parquet file.
    ///
    /// [`StructField`]: crate::schema::StructField
    /// [`ColumnMetadataKey::ColumnMappingId`]: crate::schema::ColumnMetadataKey::ColumnMappingId
    /// [`ColumnMetadataKey::ParquetFieldId`]: crate::schema::ColumnMetadataKey::ParquetFieldId
    /// [`ColumnMetadataKey::ColumnMappingNestedIds`]: crate::schema::ColumnMetadataKey::ColumnMappingNestedIds
    /// [Column Mapping]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping
    /// [IcebergCompatV2]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#iceberg-compatibility-v2
    fn write_parquet_file(
        &self,
        location: url::Url,
        data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize>;

    /// Read the footer metadata from a Parquet file without reading the data.
    ///
    /// This method reads only the Parquet file footer (metadata section), which is useful for
    /// schema inspection, compatibility checking, and determining whether parsed statistics
    /// columns are present and compatible with the current table schema.
    ///
    /// # Parameters
    ///
    /// - `file` - File metadata for the Parquet file whose footer should be read. The `size` field
    ///   should contain the actual file size to enable efficient footer reads without additional
    ///   I/O operations.
    ///
    /// # Returns
    ///
    /// A [`KernelResult`] containing a [`ParquetFooter`] with the Parquet file's metadata,
    /// including the schema converted to Delta Kernel's format.
    ///
    /// # Field IDs
    ///
    /// If the Parquet file contains field IDs (written when column mapping is enabled), they are
    /// preserved in each [`StructField`]'s metadata. Callers can access field IDs via
    /// [`StructField::get_config_value`] with [`ColumnMetadataKey::ParquetFieldId`].
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The file cannot be accessed or does not exist
    /// - The file is not a valid Parquet file
    /// - The footer cannot be read or parsed
    /// - The schema cannot be converted to Delta Kernel's format
    ///
    /// [`StructField`]: crate::schema::StructField
    /// [`StructField::get_config_value`]: crate::schema::StructField::get_config_value
    /// [`ColumnMetadataKey::ParquetFieldId`]: crate::schema::ColumnMetadataKey::ParquetFieldId
    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter>;

    /// Cancellation-aware variant of [`read_parquet_footer`].
    ///
    /// Implementations must follow the [Engine operation cancellation contract]. The provided
    /// implementation checks before delegating to [`read_parquet_footer`] but cannot interrupt the
    /// footer read after it starts.
    ///
    /// [`read_parquet_footer`]: Self::read_parquet_footer
    /// [Engine operation cancellation contract]: crate::cancellation#engine-operation-contract
    fn read_parquet_footer_with_cancellation(
        &self,
        file: &FileMeta,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<ParquetFooter> {
        check_cancelled(cancellation_token.as_ref())?;
        self.read_parquet_footer(file)
    }
}

/// The kind of object a reference passed to [`StorageHandler::check_reference`] names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ReferenceKind {
    /// A data file named by an `add`, `remove`, or `cdc` action's `path`.
    DataFile,
    /// A checkpoint sidecar named by a `sidecar` action's `path`, resolved under
    /// `_delta_log/_sidecars/`.
    Sidecar,
    /// A deletion vector stored with storage type `u`: a prefix and a Z85-encoded UUID, resolved
    /// under the table root.
    DeletionVectorRelative,
    /// A deletion vector stored with storage type `p`: an absolute path.
    DeletionVectorAbsolute,
    /// A checkpoint file named by log content, such as the V2 checkpoint `_last_checkpoint`
    /// names.
    Checkpoint,
}

/// The `Engine` trait encapsulates the functionality an engine or connector provides to operate
/// on Delta tables.
///
/// Connectors pass an implementation of this trait to Delta Kernel operations.
/// See the [Engine implementation guide] for the cross-API workflow.
///
/// [Engine implementation guide]:
/// https://docs.delta.io/kernel/rust/connector/implementing_engine.html
pub trait Engine: AsAny {
    /// Get the connector provided [`EvaluationHandler`].
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler>;

    /// Get the connector provided [`StorageHandler`]
    fn storage_handler(&self) -> Arc<dyn StorageHandler>;

    /// Get the connector provided [`JsonHandler`].
    fn json_handler(&self) -> Arc<dyn JsonHandler>;

    /// Get the connector provided [`ParquetHandler`].
    fn parquet_handler(&self) -> Arc<dyn ParquetHandler>;

    /// Get the connector provided [`PlanExecutor`], or `None` if this engine provides none.
    ///
    /// The default implementation returns `None`. A connector opts into plan-based execution by
    /// overriding this to return its executor. Repeated calls must return executors that can read
    /// relations retained through earlier calls, for example by sharing a relation store. The
    /// connector remains responsible for retaining those relations for their required lifetimes.
    #[cfg(feature = "declarative-plans")]
    fn plan_executor(&self) -> Option<Arc<dyn PlanExecutor>> {
        None
    }

    /// Get the connector provided [`PlanExecutor`], erroring if this engine provides none.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::Unsupported`] when [`plan_executor`](Self::plan_executor) is `None`.
    #[cfg(feature = "declarative-plans")]
    fn require_plan_executor(&self) -> KernelResult<Arc<dyn PlanExecutor>> {
        self.plan_executor()
            .ok_or_else(|| KernelError::unsupported("this engine does not provide a PlanExecutor"))
    }
}

// Rustdoc's documentation tests can do some things that regular unit tests can't. Here we are
// using doctests to test macros. Specifically, we are testing for failed macro invocations due
// to invalid input, not the macro output when the macro invocation is successful (which can/should
// be done in unit tests). This module is not exclusively for macro tests only so other doctests can
// also be added. https://doc.rust-lang.org/rustdoc/write-documentation/documentation-tests.html#include-items-only-when-collecting-doctests
#[cfg(doctest)]
mod doctests;

#[cfg(test)]
mod reference_check_tests;

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::schema::schema_ref;
    use crate::unit_test_utils::assert_result_error_with_message;

    #[rstest]
    #[case::valid("memory:///file", 12, None)]
    #[case::empty_file("memory:///file", 0, None)]
    #[case::large_file("memory:///file", i64::MAX, None)]
    #[case::invalid_url("not a URL", 12, Some("Invalid written file URL"))]
    #[case::negative_size("memory:///file", -1, Some("Write returned negative file size"))]
    fn file_meta_decodes_struct_rows(
        #[case] location: &str,
        #[case] size: i64,
        #[case] error: Option<&str>,
        #[values(false, true)] wrapped: bool,
    ) -> KernelResult<()> {
        // GIVEN: a row with the derived metadata field names and types.
        let schema = schema_ref! {
            not_null "location": STRING,
            not_null "size": LONG,
            not_null "lastModified": LONG,
        };
        assert_eq!(FileMeta::schema_ref(), &schema);
        let data = StructData::try_new(schema, vec![location.into(), size.into(), 7i64.into()])?;

        // WHEN: metadata is decoded through either scalar conversion entry point.
        let result = if wrapped {
            FileMeta::try_from(Scalar::Struct(data))
        } else {
            FileMeta::try_from(data)
        };

        // THEN: domain validation is preserved while the wire path becomes a URL.
        if let Some(error) = error {
            assert_result_error_with_message(result, error);
        } else {
            assert_eq!(
                result?,
                FileMeta::new(Url::parse(location)?, 7, size as u64)
            );
        }
        Ok(())
    }

    #[rstest]
    #[case::zero(0, Some(0))]
    #[case::one(1, Some(1))]
    #[case::i64_max(i64::MAX as u64, Some(i64::MAX))]
    #[case::just_over_i64_max(i64::MAX as u64 + 1, None)]
    #[case::u64_max(u64::MAX, None)]
    /// Tests `FileMeta::size_as_i64` for both success (size fits in i64) and error (size exceeds
    /// i64::MAX) paths.
    fn test_file_meta_size_as_i64(#[case] size: u64, #[case] expected: Option<i64>) {
        let meta = FileMeta::new(Url::parse("file:///x").unwrap(), 0, size);
        match expected {
            Some(v) => assert_eq!(meta.size_as_i64().unwrap(), v),
            None => assert!(
                meta.size_as_i64()
                    .unwrap_err()
                    .to_string()
                    .contains("exceeds i64::MAX")
            ),
        }
    }
}
