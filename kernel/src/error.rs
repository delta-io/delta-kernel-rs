//! Definitions of errors that the delta kernel can encounter

use std::backtrace::{Backtrace, BacktraceStatus};
use std::convert::Infallible;
use std::num::ParseIntError;
use std::str::Utf8Error;

use delta_kernel_derive::internal_api;

use crate::Version;
#[cfg(feature = "default-engine-base")]
use crate::arrow::error::ArrowError;
#[cfg(feature = "default-engine-base")]
use crate::object_store;
use crate::schema::{DataType, StructType};
use crate::table_properties::ParseIntervalError;

mod delta_error;
mod delta_error_condition;

pub use delta_error::{DeltaError, DeltaErrorParameter};
pub use delta_error_condition::DeltaErrorCondition;

/// An error returned by a Delta Kernel operation.
#[derive(Debug, thiserror::Error)]
// TODO(#2630): Remove non_exhaustive once the Engine variant is introduced.
#[non_exhaustive]
pub enum Error {
    /// A stable, user-facing Delta failure.
    #[error(transparent)]
    Delta(#[from] DeltaError),

    /// A failure represented by a kernel implementation error.
    #[error(transparent)]
    Kernel(#[from] KernelError),
}

/// Details of a failed conversion from a scalar into a Rust value.
///
/// Conversion code adds path elements as an error unwinds, producing a path from the outermost
/// value to the value that failed without carrying mutable path state through successful parsing.
#[derive(Debug)]
pub struct ScalarConversionError {
    expected: String,
    actual: String,
    // Stored innermost-first because parent context is appended as conversion errors unwind.
    path: Vec<String>,
}

impl ScalarConversionError {
    pub(crate) fn new(expected: impl Into<String>, actual: impl Into<String>) -> Self {
        Self {
            expected: expected.into(),
            actual: actual.into(),
            path: Vec::new(),
        }
    }

    fn add_path_context(mut self, element: impl Into<String>) -> Self {
        self.path.push(element.into());
        self
    }

    fn path_string(&self) -> String {
        let mut path = String::new();
        for element in self.path.iter().rev() {
            if !path.is_empty() && !element.starts_with('[') {
                path.push('.');
            }
            path.push_str(element);
        }
        path
    }
}

impl std::fmt::Display for ScalarConversionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut target = self.path_string();
        if target.is_empty() {
            target.push_str("scalar");
        }
        write!(
            f,
            "Cannot convert {target}: expected {}, found {}",
            self.expected, self.actual
        )
    }
}

impl std::error::Error for ScalarConversionError {}

/// Adds an outer path element to a scalar conversion error as nested conversion unwinds.
///
/// Other error variants are returned unchanged: a field's `TryFrom<Scalar>` implementation may
/// report a failure unrelated to scalar shape, and this helper must not reclassify it.
#[internal_api]
pub(crate) fn add_scalar_path_context(
    error: KernelError,
    element: impl Into<String>,
) -> KernelError {
    match error {
        KernelError::ScalarConversion(error) => {
            KernelError::ScalarConversion(error.add_path_context(element))
        }
        other => other,
    }
}

/// An owned, thread-safe error used as a diagnostic source.
pub type BoxedError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// A result whose error is the top-level [`Error`].
///
/// Prefer this type for public fallible Kernel APIs, including those that return only
/// [`KernelError`]. It supports both Kernel and Delta errors without requiring callers to
/// handle different result types. Use [`KernelResult`] when the API contract requires
/// [`KernelError`] rather than the top-level [`Error`].
///
/// Functions that produce or propagate a [`DeltaError`] return this type. `?` converts
/// [`KernelError`] into [`Error::Kernel`]. Preserve the top-level error rather than converting
/// it back into a [`KernelError`]. Foreign errors that convert to [`KernelError`] but not
/// directly to [`Error`] need `.map_err(KernelError::from)?` because `?` applies only one
/// conversion.
pub type Result<T> = std::result::Result<T, Error>;

/// A `Send` iterator of [`Result<T>`] items.
///
/// Use `impl ResultIterator<T>` for unboxed streams. At `dyn` and stored-iterator
/// boundaries, erase with `Box<dyn ResultIterator<T>>` (`'static`) or
/// `Box<dyn ResultIterator<T> + '_>` (borrowed).
///
/// ```
/// use delta_kernel::{Result, ResultIterator};
///
/// fn values() -> impl ResultIterator<i32> {
///     [Ok(1), Ok(2)].into_iter()
/// }
///
/// assert_eq!(values().collect::<Result<Vec<_>>>()?, vec![1, 2]);
/// # Ok::<(), delta_kernel::Error>(())
/// ```
pub trait ResultIterator<T>: Iterator<Item = Result<T>> + Send {}

impl<T, I> ResultIterator<T> for I where I: Iterator<Item = Result<T>> + Send {}

/// A result whose error defaults to [`KernelError`].
///
/// Internal helpers that do not produce or propagate [`DeltaError`] can use this type, including
/// helpers whose callers add context to construct a Delta error. New public fallible APIs use
/// [`Result`] by default. Contract or caller requirements, or a disproportionate migration, can
/// justify retaining this type. See [`Result`] for return-type selection.
pub type KernelResult<T, E = KernelError> = std::result::Result<T, E>;

/// A `Send` iterator of [`KernelResult<T>`] items.
///
/// Use `impl KernelResultIterator<T>` for unboxed streams. At `dyn` and stored-iterator
/// boundaries, erase with `Box<dyn KernelResultIterator<T>>` (`'static`) or
/// `Box<dyn KernelResultIterator<T> + '_>` (borrowed).
pub trait KernelResultIterator<T>: Iterator<Item = KernelResult<T>> + Send {}

impl<T, I> KernelResultIterator<T> for I where I: Iterator<Item = KernelResult<T>> + Send {}

/// An error validating connector-provided state for snapshot construction.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SnapshotHintError {
    /// A hint was combined with a log tail.
    #[error("Invalid snapshot hint: A snapshot hint cannot be combined with a log tail")]
    LogTail,
    /// A hint was combined with incremental CRC replay.
    #[error(
        "Invalid snapshot hint: A snapshot hint cannot be combined with incremental CRC replay"
    )]
    IncrementalReplay,
    /// The builder requested a version different from the hint's version.
    #[error(
        "Invalid snapshot hint: Requested version {requested} does not match snapshot hint version {hint}"
    )]
    VersionMismatch {
        /// The version requested from the snapshot builder.
        requested: Version,
        /// The version described by the snapshot hint.
        hint: Version,
    },
    /// The maximum catalog version differs from the hint when no time-travel version was
    /// requested.
    #[error(
        "Invalid snapshot hint: Max catalog version {max_catalog_version} does not match snapshot \
         hint version {hint}"
    )]
    MaxCatalogVersionMismatch {
        /// The maximum version ratified by the catalog.
        max_catalog_version: Version,
        /// The version described by the snapshot hint.
        hint: Version,
    },
    /// Retained for compatibility. Snapshot construction accepts log compaction files and does
    /// not return this variant.
    #[deprecated(note = "snapshot hints support log compaction; this error is not returned")]
    #[error("Invalid snapshot hint: deprecated log compaction error")]
    LogCompaction,
    /// A supplied log file is not beneath the table's `_delta_log` root.
    #[error("Invalid snapshot hint: log path '{path}' is not beneath log root '{log_root}'")]
    LogPathOutsideRoot {
        /// The supplied log file path.
        path: String,
        /// The expected table log root.
        log_root: String,
    },
    /// The supplied log files cannot form a valid log segment.
    #[error("Invalid snapshot hint: supplied log files do not form a valid log segment")]
    LogSegment {
        /// The log-segment construction error.
        #[source]
        source: Box<KernelError>,
    },
    /// The hint includes a published version after its snapshot version.
    #[error("Invalid snapshot hint: max_published_version exceeds snapshot hint version {hint}")]
    MaxPublishedVersion {
        /// The version described by the snapshot hint.
        hint: Version,
    },
    /// The hint has neither a complete checkpoint nor replay coverage starting at version zero.
    #[error("Invalid snapshot hint: snapshot history does not start at version 0")]
    MissingHistoryAnchor,
    /// The supplied CRC describes a different table version.
    #[error("Invalid snapshot hint: CRC version {crc} does not match snapshot hint version {hint}")]
    CrcVersion {
        /// The version described by the CRC.
        crc: Version,
        /// The version described by the snapshot hint.
        hint: Version,
    },
    /// The supplied CRC protocol differs from the hint protocol.
    #[error("Invalid snapshot hint: CRC protocol does not match snapshot hint protocol")]
    CrcProtocol,
    /// The supplied CRC metadata differs from the hint metadata.
    #[error("Invalid snapshot hint: CRC metadata does not match snapshot hint metadata")]
    CrcMetadata,
    /// A connector reported invalid snapshot-hint state, optionally with an underlying error.
    #[error("Invalid snapshot hint: {message}")]
    Connector {
        /// A description of the invalid connector state.
        message: String,
        /// The underlying validation error, if available.
        #[source]
        source: Option<Box<KernelError>>,
    },
}

impl From<SnapshotHintError> for KernelError {
    fn from(error: SnapshotHintError) -> Self {
        Box::new(error).into()
    }
}

/// All the types of errors that the kernel can run into
#[non_exhaustive]
#[derive(thiserror::Error, Debug)]
pub enum KernelError {
    /// An error paired with a backtrace captured by [`KernelError::with_backtrace`].
    #[error("{source}\n{backtrace}")]
    Backtraced {
        source: Box<Self>,
        backtrace: Box<Backtrace>,
    },

    /// An error performing operations on arrow data
    #[cfg(feature = "default-engine-base")]
    #[error(transparent)]
    Arrow(ArrowError),

    #[error("Error writing checkpoint: {0}")]
    CheckpointWrite(String),

    /// User tried to convert engine data to the wrong type
    #[error("Invalid engine data type. Could not convert to {0}")]
    EngineDataType(String),

    /// Could not extract the specified type
    #[error("Error extracting type {0}: {1}")]
    Extract(&'static str, &'static str),

    /// A scalar could not be converted into the requested Rust value.
    #[error(transparent)]
    ScalarConversion(#[from] ScalarConversionError),

    /// A generic error with a message
    #[error("Generic delta kernel error: {0}")]
    Generic(String),

    /// Commit range configuration or construction failed.
    #[error("Commit range error: {0}")]
    CommitRange(String),

    /// A generic error wrapping another error
    #[error("Generic error: {source}")]
    GenericError {
        /// Source error
        source: BoxedError,
    },

    /// A catalog operation failed or returned an invalid response.
    ///
    /// Use the source to decide whether retrying is appropriate.
    #[error("Catalog error: {source}")]
    CatalogError {
        /// The original catalog request or response validation error.
        source: BoxedError,
    },

    /// An error involving the maximum catalog-ratified version when building a snapshot.
    #[error("Max catalog version error: {0}")]
    MaxCatalogVersion(String),

    /// The supplied log tail contains adjacent versions that are not contiguous.
    #[error("Log tail versions {first_version} and {second_version} are not contiguous")]
    LogTailVersionsNotContiguous {
        /// Earlier version in the invalid adjacent pair.
        first_version: Version,
        /// Later version in the invalid adjacent pair.
        second_version: Version,
    },

    /// Some kind of [`std::io::Error`]
    #[error(transparent)]
    IOError(std::io::Error),

    /// An internal error that means kernel found an unexpected situation, which is likely a bug
    #[error("Internal error {0}. This is a kernel bug, please report.")]
    InternalError(String),

    /// An error enountered while working with parquet data
    #[cfg(feature = "default-engine-base")]
    #[error("Arrow error: {0}")]
    Parquet(#[from] crate::parquet::errors::ParquetError),

    /// An error interacting with the object_store crate
    // We don't use [#from] object_store::Error here as our From impl transforms
    // object_store::Error::NotFound into Self::FileNotFound
    #[cfg(feature = "default-engine-base")]
    #[error("Error interacting with object store: {0}")]
    ObjectStore(object_store::Error),

    /// An error working with paths from the object_store crate
    #[cfg(feature = "default-engine-base")]
    #[error("Object store path error: {0}")]
    ObjectStorePath(#[from] object_store::path::Error),

    #[cfg(feature = "default-engine-base")]
    #[error("Reqwest Error: {0}")]
    Reqwest(#[from] reqwest::Error),

    /// A specified file could not be found
    #[error("File not found: {0}")]
    FileNotFound(String),

    /// A column was requested, but not found
    #[error("{0}")]
    MissingColumn(String),

    /// The connector-provided partition values are invalid (missing/extra/duplicate keys,
    /// or a value type does not match the schema column type).
    #[error("Invalid partition values: {0}")]
    InvalidPartitionValues(String),

    /// A column was specified with a specific type, but it is not of that type
    #[error("Expected column type: {0}")]
    UnexpectedColumnType(String),

    /// Data was expected, but not found
    #[error("Expected is missing: {0}")]
    MissingData(String),

    /// No table versions were found for the requested log operation.
    #[error("No table version found.")]
    EmptyLog,

    /// One or more table versions required by a log operation are unavailable.
    ///
    /// The payload is the lowest version that the operation requires but cannot obtain.
    #[error("Table version {0} is missing or unavailable for this log operation.")]
    MissingVersion(Version),

    /// Original commit metadata is not retained for every version in the required inclusive range.
    ///
    /// This does not establish that the files are absent from storage. A connector can discover
    /// original commits and retry at the same snapshot version, preserving catalog visibility
    /// bounds.
    #[error("original commit metadata is unavailable for versions {start_version}..={end_version}")]
    OriginalCommitsUnavailable {
        /// First version required by the operation, not necessarily the first missing original
        /// commit.
        start_version: Version,
        /// Last version required by the operation.
        end_version: Version,
    },

    /// The commit at `version` conflicted, but Kernel could not list or validate the winning
    /// commits. This error is not retryable and gives no winners.
    ///
    /// Kernel checks the table and the start version of the winners.
    ///
    /// If `with_transaction_id` was set, check whether the first attempt landed before you rebase
    /// or fail. See [`ConflictView`](crate::transaction::ConflictView).
    #[error("Could not list or validate the winning commits at version {version}: {source}")]
    ConflictWinnersUnavailable {
        /// The version that the attempted commit targets.
        version: Version,
        /// The error from `get_winning_commits`, as the committer returned it, or the failed
        /// check of the listed winners. It can be any `Error`.
        source: Box<Error>,
    },

    /// A retried commit call conflicted, so an earlier attempt of the transaction may have landed
    /// at `version`. Check whether it landed before you write the changes again. See
    /// [`ConflictView`](crate::transaction::ConflictView) for the check.
    ///
    /// Metrics count this outcome as a `Conflict` failure.
    #[error(
        "The outcome of the commit at version {version} is unknown: a retried commit call \
         conflicted, so an earlier attempt may have landed. Check the table before you write the \
         changes again."
    )]
    CommitOutcomeUnknown {
        /// The version that the attempted commit targets.
        version: Version,
    },

    /// The requested start version is unavailable from the queried log segment, though later
    /// versions remain.
    #[error(
        "Start version {requested} is not available; earliest available version is {earliest}."
    )]
    StartVersionNotFound {
        /// The start version the caller requested.
        requested: Version,
        /// The earliest version servable from the queried log segment (always > `requested`).
        /// This is the lowest version this producer can serve, not a promise about the lowest
        /// version readable on disk: a checkpoint may have trimmed the segment past commits a
        /// path-based read could still serve.
        earliest: Version,
    },

    /// A table version required by an operation has not been published to the Delta log.
    ///
    /// The payload is the first unpublished version.
    #[error("Table version {0} has not been published to the Delta log.")]
    UnpublishedVersion(Version),

    /// An error occurred while working with deletion vectors
    #[error("Deletion Vector error: {0}")]
    DeletionVector(String),

    /// A selection vector is larger than data length
    #[error("Selection vector is larger than data length: {0}")]
    InvalidSelectionVector(String),

    /// Transaction state is invalid for the requested operation
    #[error("Invalid transaction state: {0}")]
    InvalidTransactionState(String),

    /// A specified URL was invalid
    #[error("Invalid url: {0}")]
    InvalidUrl(#[from] url::ParseError),

    /// serde encountered malformed json
    #[error(transparent)]
    MalformedJson(serde_json::Error),

    /// There was no metadata action in the delta log
    #[error("No table metadata found in delta log.")]
    MissingMetadata,

    /// There was no protocol action in the delta log
    #[error("No protocol found in delta log.")]
    MissingProtocol,

    /// Invalid protocol action was read from the log
    #[error("Invalid protocol action in the delta log: {0}")]
    InvalidProtocol(String),

    /// Neither metadata nor protocol could be found in the delta log
    #[error("No table metadata or protocol found in delta log.")]
    MissingMetadataAndProtocol,

    /// A string failed to parse as the specified data type
    #[error("Failed to parse value '{0}' as '{1}'")]
    ParseError(String, DataType),

    /// A tokio executor failed to join a task
    #[error("Join failure: {0}")]
    JoinFailure(String),

    /// Could not convert to string from utf-8
    #[error("Could not convert to string from utf-8: {0}")]
    Utf8Error(#[from] Utf8Error),

    /// Could not parse an integer
    #[error("Could not parse int: {0}")]
    ParseIntError(#[from] ParseIntError),

    #[error("Invalid column mapping mode: {0}")]
    InvalidColumnMappingMode(String),

    /// Asked for a table at an invalid location
    #[error("Invalid table location: {0}.")]
    InvalidTableLocation(String),

    /// Precision or scale not compliant with delta specification
    #[error("Invalid decimal: {0}")]
    InvalidDecimal(String),

    /// Interval value cannot be represented by its declared qualifier
    #[error("Invalid interval: {0}")]
    InvalidInterval(String),

    /// The `uri` of a `file` value has a form that kernel doesn't resolve; see
    /// [`resolve_file_uri`](crate::resolve_file_uri).
    #[error("Unsupported file uri: {0}")]
    UnsupportedFileUri(String),

    /// Kernel cannot create a location for a new file that a `file` value references, because the
    /// table's write location or the requested extension is unsupported; see
    /// [`BoundWriteContext::new_referenced_file_path`].
    ///
    /// [`BoundWriteContext::new_referenced_file_path`]:
    ///     crate::transaction::BoundWriteContext::new_referenced_file_path
    #[error("Cannot create a referenced file path: {0}")]
    UnsupportedReferencedFilePath(String),

    /// Invalid CRS or other parameter for a Geometry / Geography type
    #[error("Invalid geo parameters: {0}")]
    InvalidGeoParams(String),

    /// Inconsistent data passed to struct scalar
    #[error("Invalid struct data: {0}")]
    InvalidStructData(String),

    /// Expressions did not parse or evaluate correctly
    #[error("Invalid expression evaluation: {0}")]
    InvalidExpressionEvaluation(String),

    /// Unable to parse the name of a log path
    #[error("Invalid log path: {0}")]
    InvalidLogPath(String),

    /// The assembled log segment is inconsistent with its declared file kinds, ordering, or
    /// version bounds. Malformed checkpoint file sets use [`KernelError::InvalidCheckpoint`].
    #[error("Invalid log segment: {0}")]
    InvalidLogSegment(String),

    /// Snapshot-hint validation failed. Log-segment errors caused by supplied hint state,
    /// including invalid paths and checkpoints, are wrapped in `SnapshotHintError::LogSegment`.
    /// Failures outside hint validation retain their existing categories.
    #[error(transparent)]
    SnapshotHint(#[from] Box<SnapshotHintError>),

    /// The file already exists at the path, prohibiting a non-overwrite write
    #[error("File already exists: {0}")]
    FileAlreadyExists(String),

    /// A Delta table was found during create-table validation.
    ///
    /// The payload is the caller-supplied table path, not the normalized table URL. Concurrent
    /// create attempts that pass validation surface as a commit conflict instead of this error.
    #[error("Table already exists at path: {0}")]
    TableAlreadyExistsAtPath(String),

    /// Some functionality is currently unsupported
    #[error("Unsupported: {0}")]
    Unsupported(String),

    /// Cannot write a version checksum (CRC) file for this snapshot
    #[error("Checksum write unsupported: {0}")]
    ChecksumWriteUnsupported(String),

    /// A retention table property has a malformed or unsupported interval.
    #[error(transparent)]
    ParseIntervalError(#[from] ParseIntervalError),

    #[error("Change data feed is unsupported for the table at version {0}")]
    ChangeDataFeedUnsupported(Version),

    /// Row tracking (`delta.enableRowTracking`) must be enabled for the entire version range of a
    /// row-tracking change feed, but it is not enabled at the given version.
    #[error(
        "Row tracking (delta.enableRowTracking) must be enabled for the entire row-tracking change \
         feed range, but it is not enabled at version {0}"
    )]
    RowTrackingChangeFeedUnsupported(Version),

    #[error("Change data feed encountered incompatible schema. Expected {0}, got {1}")]
    ChangeDataFeedIncompatibleSchema(String, String),

    /// Invalid checkpoint files
    #[error("Invalid Checkpoint: {0}")]
    InvalidCheckpoint(String),

    /// Schema mismatch has occurred or invalid/not-kernel-supported schema used somewhere
    #[error("Schema error: {0}")]
    Schema(String),

    /// Validation error for file statistics (e.g., missing required clustering column stats)
    #[error("Stats validation error: {0}")]
    StatsValidation(String),

    /// Error during log history operations (timestamp queries, version lookups)
    #[error(transparent)]
    LogHistory(#[from] Box<crate::history_manager::error::LogHistoryError>),

    #[cfg(feature = "declarative-plans")]
    #[error(
        "Declarative plan execution yielded the incorrect type: expected PlanResult::{expected}, got PlanResult::{actual}"
    )]
    PlanResultTypeMismatch {
        expected: &'static str,
        actual: &'static str,
    },

    /// The operation was cancelled via a [`CancellationToken`](crate::CancellationToken).
    ///
    /// Surfaced by cancellation-aware operations when a cancellation is detected. See the
    /// [Engine operation cancellation contract](crate::cancellation#engine-operation-contract).
    #[error("Operation cancelled")]
    Cancelled,
}

// Convenience constructors for KernelError types that take a String argument
impl KernelError {
    pub(crate) fn scalar_conversion(
        expected: impl Into<String>,
        actual: impl Into<String>,
    ) -> Self {
        ScalarConversionError::new(expected, actual).into()
    }

    pub(crate) fn checkpoint_write(msg: impl ToString) -> Self {
        Self::CheckpointWrite(msg.to_string())
    }

    pub fn generic_err(source: impl Into<BoxedError>) -> Self {
        Self::GenericError {
            source: source.into(),
        }
    }
    pub fn generic(msg: impl ToString) -> Self {
        Self::Generic(msg.to_string())
    }
    pub fn file_not_found(path: impl ToString) -> Self {
        Self::FileNotFound(path.to_string())
    }
    pub fn missing_column(name: impl ToString) -> Self {
        Self::MissingColumn(name.to_string()).with_backtrace()
    }
    pub fn unexpected_column_type(name: impl ToString) -> Self {
        Self::UnexpectedColumnType(name.to_string())
    }
    pub fn invalid_partition_values(msg: impl ToString) -> Self {
        Self::InvalidPartitionValues(msg.to_string())
    }
    pub fn missing_data(name: impl ToString) -> Self {
        Self::MissingData(name.to_string())
    }
    pub fn deletion_vector(msg: impl ToString) -> Self {
        Self::DeletionVector(msg.to_string())
    }
    pub fn engine_data_type(msg: impl ToString) -> Self {
        Self::EngineDataType(msg.to_string())
    }
    pub fn join_failure(msg: impl ToString) -> Self {
        Self::JoinFailure(msg.to_string())
    }
    pub fn invalid_table_location(location: impl ToString) -> Self {
        Self::InvalidTableLocation(location.to_string())
    }
    pub fn invalid_column_mapping_mode(mode: impl ToString) -> Self {
        Self::InvalidColumnMappingMode(mode.to_string())
    }
    pub fn invalid_decimal(msg: impl ToString) -> Self {
        Self::InvalidDecimal(msg.to_string())
    }
    /// Creates an InvalidInterval error. The message explains why the interval value cannot be
    /// represented by its qualifier.
    pub fn invalid_interval(msg: impl ToString) -> Self {
        Self::InvalidInterval(msg.to_string())
    }
    /// Creates an UnsupportedFileUri error. The message names the `uri` and why it is not
    /// supported.
    pub fn unsupported_file_uri(msg: impl ToString) -> Self {
        Self::UnsupportedFileUri(msg.to_string())
    }
    /// Creates an UnsupportedReferencedFilePath error. The message says whether the write location
    /// or the extension is invalid or unsupported, and why.
    pub fn unsupported_referenced_file_path(msg: impl ToString) -> Self {
        Self::UnsupportedReferencedFilePath(msg.to_string())
    }
    #[cfg(feature = "geo-type-in-dev")]
    pub fn invalid_geo_params(msg: impl ToString) -> Self {
        Self::InvalidGeoParams(msg.to_string())
    }
    pub fn invalid_struct_data(msg: impl ToString) -> Self {
        Self::InvalidStructData(msg.to_string())
    }
    pub fn invalid_expression(msg: impl ToString) -> Self {
        Self::InvalidExpressionEvaluation(msg.to_string())
    }
    pub(crate) fn invalid_log_path(msg: impl ToString) -> Self {
        Self::InvalidLogPath(msg.to_string())
    }

    pub(crate) fn invalid_log_segment(msg: impl ToString) -> Self {
        Self::InvalidLogSegment(msg.to_string())
    }

    /// Wraps the error from listing or validating the winners of a conflict at `version`.
    pub(crate) fn conflict_winners_unavailable(version: Version, source: Error) -> Self {
        Self::ConflictWinnersUnavailable {
            version,
            source: Box::new(source),
        }
    }

    pub fn internal_error(msg: impl ToString) -> Self {
        Self::InternalError(msg.to_string()).with_backtrace()
    }

    pub fn invalid_protocol(msg: impl ToString) -> Self {
        Self::InvalidProtocol(msg.to_string())
    }

    pub fn invalid_transaction_state(msg: impl ToString) -> Self {
        Self::InvalidTransactionState(msg.to_string())
    }

    /// Creates a [`KernelError::CommitOutcomeUnknown`] for the commit at `version`.
    pub(crate) fn commit_outcome_unknown(version: Version) -> Self {
        Self::CommitOutcomeUnknown { version }
    }

    pub fn unsupported(msg: impl ToString) -> Self {
        Self::Unsupported(msg.to_string())
    }
    pub fn change_data_feed_unsupported(version: impl Into<Version>) -> Self {
        Self::ChangeDataFeedUnsupported(version.into())
    }
    /// Creates a [`KernelError::RowTrackingChangeFeedUnsupported`] for the given version, used
    /// when row tracking is not enabled at some point in a row-tracking change feed's version
    /// range.
    pub(crate) fn row_tracking_change_feed_unsupported(version: impl Into<Version>) -> Self {
        Self::RowTrackingChangeFeedUnsupported(version.into())
    }
    pub(crate) fn change_data_feed_incompatible_schema(
        expected: &StructType,
        actual: &StructType,
    ) -> Self {
        Self::ChangeDataFeedIncompatibleSchema(expected.to_string(), actual.to_string())
    }

    /// Creates an incompatible-schema error that identifies the version of `actual`.
    pub(crate) fn change_data_feed_incompatible_schema_at_version(
        expected: &StructType,
        actual: &StructType,
        version: Version,
    ) -> Self {
        Self::ChangeDataFeedIncompatibleSchema(
            expected.to_string(),
            format!("schema at version {version}: {actual}"),
        )
    }

    pub fn invalid_checkpoint(msg: impl ToString) -> Self {
        Self::InvalidCheckpoint(msg.to_string())
    }

    pub fn schema(msg: impl ToString) -> Self {
        Self::Schema(msg.to_string())
    }

    pub fn stats_validation(msg: impl ToString) -> Self {
        Self::StatsValidation(msg.to_string())
    }

    #[cfg(feature = "declarative-plans")]
    pub fn plan_result_type_mismatch(expected: &'static str, actual: &'static str) -> Self {
        Self::PlanResultTypeMismatch { expected, actual }
    }

    /// Returns the first error that is not wrapped by [`KernelError::Backtraced`].
    ///
    /// If this error has no backtrace wrapper, this returns `self`.
    pub fn without_backtrace(&self) -> &Self {
        match self {
            Self::Backtraced { source, .. } => source.without_backtrace(),
            error => error,
        }
    }

    /// Captures a backtrace when enabled by Rust's backtrace environment settings.
    ///
    /// See [`Backtrace::capture`] for configuration and platform support.
    #[must_use]
    pub fn with_backtrace(self) -> Self {
        let backtrace = Backtrace::capture();
        match backtrace.status() {
            BacktraceStatus::Captured => Self::Backtraced {
                source: Box::new(self),
                backtrace: Box::new(backtrace),
            },
            _ => self,
        }
    }
}

macro_rules! from_with_backtrace(
    ( $(($error_type: ty, $error_variant: ident)), * ) => {
        $(
            impl From<$error_type> for KernelError {
                fn from(value: $error_type) -> Self {
                    Self::$error_variant(value).with_backtrace()
                }
            }
        )*
    };
);

from_with_backtrace!(
    (serde_json::Error, MalformedJson),
    (std::io::Error, IOError)
);

#[cfg(feature = "default-engine-base")]
impl From<ArrowError> for KernelError {
    fn from(value: ArrowError) -> Self {
        Self::Arrow(value).with_backtrace()
    }
}

#[cfg(feature = "default-engine-base")]
impl From<object_store::Error> for KernelError {
    fn from(value: object_store::Error) -> Self {
        match value {
            object_store::Error::NotFound { path, .. } => Self::file_not_found(path),
            err => Self::ObjectStore(err),
        }
    }
}

/// This impl is needed so the `?` operator can auto-convert `KernelResult<T, Infallible>` to
/// `KernelResult<T>`. For example, `TryFrom` impls for infallible conversions use `Infallible` as
/// their error type, and this allows those results to be propagated with `?` in functions
/// returning `KernelResult`. The match is unreachable since `Infallible` has no variants.
impl From<Infallible> for KernelError {
    fn from(value: Infallible) -> Self {
        match value {}
    }
}

/// Classifies a partition parse failure after obsolete file actions have been removed.
pub(crate) fn partition_value_error(error: KernelError) -> Error {
    if let KernelError::ParseError(value, data_type) = error.without_backtrace() {
        Error::Delta(DeltaError::failed_cast_partition_value(
            &value.clone(),
            &data_type.clone(),
            Some(Box::new(error)),
        ))
    } else {
        Error::Kernel(error)
    }
}
