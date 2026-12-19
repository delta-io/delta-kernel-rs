//! Typed access to individual entries of a metadata configuration map.
//!
//! Property parsers validate individual values; consumers enforce cross-property and operation
//! requirements. Retention definitions reject explicit nanosecond units. String-valued properties
//! return owned values. A feature-enablement default does not imply protocol support.

use std::any::Any;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::fmt;
use std::num::NonZero;
use std::ptr::from_ref;
use std::sync::{Arc, LazyLock, OnceLock, PoisonError, RwLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::deserialize::{parse_bool, parse_column_names, parse_non_negative, parse_positive_int};
use super::interval::{ParseIntervalError, parse_interval};
use super::{
    CHECK_CONSTRAINT_PREFIX, CheckpointPolicy, DataSkippingNumIndexedCols, IsolationLevel,
    ParquetCompressionCodec,
};
use crate::expressions::{ColumnName, Scalar};
use crate::schema::DataType;
use crate::schema::derive_macro_utils::ToDataType;
use crate::table_features::{
    ColumnMappingMode, SET_TABLE_FEATURE_SUPPORTED_PREFIX, SET_TABLE_FEATURE_SUPPORTED_VALUE,
};
use crate::{KernelError, KernelResult};

/// A typed property definition with its canonical key, parser, and optional default.
///
/// The parser validates a single value. Cached access uses a static definition. Cross-property and
/// operation-specific checks remain the responsibility of the operation using the value.
pub struct TableProperty<T, E> {
    key: &'static str,
    default: Option<&'static str>,
    parse: fn(&str) -> Result<T, E>,
}

impl<T, E> TableProperty<T, E> {
    /// Defines a property by its key, optional raw default, and value parser.
    pub const fn new(
        key: &'static str,
        default: Option<&'static str>,
        parse: fn(&str) -> Result<T, E>,
    ) -> Self {
        Self {
            key,
            default,
            parse,
        }
    }

    /// Parses and validates one raw value.
    pub fn parse(&self, value: &str) -> Result<T, E> {
        (self.parse)(value)
    }

    /// Returns the canonical metadata key for this definition.
    pub const fn key(&self) -> &'static str {
        self.key
    }

    pub(super) const fn raw_default(&self) -> Option<&'static str> {
        self.default
    }
}

/// An invalid value encountered while accessing a stored table property.
#[derive(Clone, Debug, thiserror::Error)]
#[error("Invalid value '{value}' for table property '{key}': {source}")]
pub struct TablePropertyError<E> {
    /// Canonical property key.
    pub key: &'static str,
    /// Raw value that failed to parse.
    pub value: String,
    /// The property's parser error.
    #[source]
    pub source: E,
}

/// A family of properties whose keys share a prefix and end with a caller-supplied name.
pub struct TablePropertyFamily<T, E> {
    prefix: &'static str,
    parse: fn(&str) -> Result<T, E>,
}

impl<T, E> TablePropertyFamily<T, E> {
    /// Parses a raw value for a member of this family.
    pub fn parse(&self, value: &str) -> Result<T, E> {
        (self.parse)(value)
    }
}

/// An invalid value for a named member of a property family.
#[derive(Clone, Debug, thiserror::Error)]
#[error("Invalid value '{value}' for table property '{key}': {source}")]
pub struct NamedTablePropertyError<E> {
    /// Full property key.
    pub key: String,
    /// Raw value that failed to parse.
    pub value: String,
    /// The property's parser error.
    #[source]
    pub source: E,
}

impl<E: std::error::Error + Send + Sync + 'static> From<TablePropertyError<E>>
    for crate::KernelError
{
    fn from(error: TablePropertyError<E>) -> Self {
        Self::generic_err(error)
    }
}

impl<E: std::error::Error + Send + Sync + 'static> From<TablePropertyError<E>> for crate::Error {
    fn from(error: TablePropertyError<E>) -> Self {
        crate::KernelError::from(error).into()
    }
}

impl<E: std::error::Error + Send + Sync + 'static> From<NamedTablePropertyError<E>>
    for crate::KernelError
{
    fn from(error: NamedTablePropertyError<E>) -> Self {
        Self::generic_err(error)
    }
}

impl<E: std::error::Error + Send + Sync + 'static> From<NamedTablePropertyError<E>>
    for crate::Error
{
    fn from(error: NamedTablePropertyError<E>) -> Self {
        crate::KernelError::from(error).into()
    }
}

/// Stored table properties with lazy, cached typed access.
///
/// Construction preserves all entries without parsing. [`Self::get`] and [`Self::get_or_default`]
/// parse and validate only the requested value, caching both successes and errors. Defaults apply
/// only when a property is absent. Use [`Self::validate_known`] to audit known stored values.
/// Cross-property and operation-specific requirements are checked by the operation using them.
/// Cloning this collection copies the raw configuration and starts with empty caches. Snapshots
/// share their metadata's collection and return a reference to it.
///
/// ```
/// use std::collections::HashMap;
/// use delta_kernel::table_properties::{APPEND_ONLY_PROPERTY, TableProperties};
///
/// let configuration: HashMap<String, String> = HashMap::from([("delta.appendOnly".to_owned(), "true".to_owned())]);
/// let properties = TableProperties::new(configuration);
/// assert_eq!(properties.get(&APPEND_ONLY_PROPERTY)?, Some(true));
/// # Ok::<(), delta_kernel::Error>(())
/// ```
#[derive(Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TableProperties {
    raw_configuration: HashMap<String, String>,
    #[serde(skip)]
    parsed_configuration: ParsedPropertyCache,
    #[serde(skip)]
    unknown: OnceLock<HashMap<String, String>>,
}

impl fmt::Debug for TableProperties {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableProperties")
            .field("raw_configuration", &self.raw_configuration)
            .finish_non_exhaustive()
    }
}

impl Clone for TableProperties {
    fn clone(&self) -> Self {
        Self::new(self.raw_configuration.clone())
    }
}

impl PartialEq for TableProperties {
    fn eq(&self, other: &Self) -> bool {
        self.raw_configuration == other.raw_configuration
    }
}

impl Eq for TableProperties {}

impl From<HashMap<String, String>> for TableProperties {
    fn from(configuration: HashMap<String, String>) -> Self {
        Self::new(configuration)
    }
}

// Metadata retains the raw map's schema and encoding while sharing its property caches.
impl ToDataType for Arc<TableProperties> {
    fn to_data_type() -> DataType {
        HashMap::<String, String>::to_data_type()
    }
}

impl From<Arc<TableProperties>> for Scalar {
    fn from(properties: Arc<TableProperties>) -> Self {
        Arc::unwrap_or_clone(properties).raw_configuration.into()
    }
}

impl TryFrom<Scalar> for Arc<TableProperties> {
    type Error = KernelError;

    fn try_from(value: Scalar) -> KernelResult<Self> {
        HashMap::<String, String>::try_from(value)
            .map(|configuration| Arc::new(TableProperties::new(configuration)))
    }
}

// Static definition identity keeps parsers with the same metadata key in separate cache entries.
#[derive(Clone, PartialEq, Eq, Hash)]
struct ParsedPropertyKey {
    definition: usize,
    key: Cow<'static, str>,
}

type ParsedPropertyEntries = HashMap<ParsedPropertyKey, Arc<dyn Any + Send + Sync>>;
type ParsedPropertyCache = RwLock<ParsedPropertyEntries>;

// Keep classification and full-property audits in sync with the same definitions.
macro_rules! stored_properties {
    ($callback:ident) => {
        $callback!(
            APPEND_ONLY_PROPERTY,
            AUTO_COMPACT_PROPERTY,
            OPTIMIZE_WRITE_PROPERTY,
            CHECKPOINT_INTERVAL_PROPERTY,
            CHECKPOINT_STATS_AS_JSON,
            CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY,
            COLUMN_MAPPING_MODE_PROPERTY,
            COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY,
            DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY,
            DATA_SKIPPING_STATS_COLUMNS_PROPERTY,
            DELETED_FILE_RETENTION_DURATION_PROPERTY,
            ENABLE_CHANGE_DATA_FEED_PROPERTY,
            ENABLE_DELETION_VECTORS_PROPERTY,
            ENABLE_TYPE_WIDENING_PROPERTY,
            ENABLE_ICEBERG_COMPAT_V1_PROPERTY,
            ENABLE_ICEBERG_COMPAT_V2_PROPERTY,
            ENABLE_ICEBERG_COMPAT_V3_PROPERTY,
            ENABLE_ICEBERG_NATIVE_V4_PROPERTY,
            ENABLE_ICEBERG_WRITER_COMPAT_V1_PROPERTY,
            ENABLE_ICEBERG_WRITER_COMPAT_V3_PROPERTY,
            ENABLE_VARIANT_SHREDDING_PROPERTY,
            ISOLATION_LEVEL_PROPERTY,
            LOG_RETENTION,
            ENABLE_EXPIRED_LOG_CLEANUP_PROPERTY,
            RANDOMIZE_FILE_PREFIXES_PROPERTY,
            RANDOM_PREFIX_LENGTH_PROPERTY,
            SET_TRANSACTION_RETENTION_DURATION_PROPERTY,
            TARGET_FILE_SIZE_PROPERTY,
            TUNE_FILE_SIZES_FOR_REWRITES_PROPERTY,
            CHECKPOINT_POLICY_PROPERTY,
            ENABLE_ROW_TRACKING_PROPERTY,
            MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY,
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY,
            ROW_TRACKING_SUSPENDED_PROPERTY,
            PARQUET_FORMAT_VERSION_PROPERTY,
            PARQUET_COMPRESSION_CODEC_PROPERTY,
            ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY,
            IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY,
            IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY,
            FILE_TYPE_WRITE_LOCATION_PROPERTY,
            CHECKPOINT_RETENTION_PROPERTY,
        )
    };
}

macro_rules! known_keys {
    ($($property:ident),* $(,)?) => {
        HashSet::from([$($property.key()),*])
    };
}

fn is_known_stored_property(key: &str) -> bool {
    static KEYS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| stored_properties!(known_keys));
    KEYS.contains(key) || key.starts_with(CHECK_CONSTRAINT_PREFIX)
}

impl TableProperties {
    /// Takes ownership of stored configuration without parsing its entries.
    pub fn new(raw_configuration: HashMap<String, String>) -> Self {
        Self {
            raw_configuration,
            parsed_configuration: RwLock::default(),
            unknown: OnceLock::new(),
        }
    }

    /// Returns all stored property keys and their original values.
    pub fn as_map(&self) -> &HashMap<String, String> {
        &self.raw_configuration
    }

    /// Returns unrecognized keys and their original values, caching the classification.
    ///
    /// Known keys with malformed values remain known and are available through [`Self::as_map`].
    pub fn unknown_properties(&self) -> &HashMap<String, String> {
        self.unknown.get_or_init(|| {
            self.raw_configuration
                .iter()
                .filter(|(key, _)| !is_known_stored_property(key))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        })
    }

    /// Validates every recognized stored property without checking cross-property invariants.
    ///
    /// Unknown keys are ignored. Use this for an explicit audit; ordinary reads validate only
    /// the property they access. Writers must separately enforce operation-specific constraints.
    pub fn validate_known(&self) -> crate::Result<()> {
        macro_rules! validate {
            ($($property:ident),* $(,)?) => {
                $(self.get(&$property)?;)*
            };
        }
        stored_properties!(validate);
        Ok(())
    }

    /// Returns the parsed value, or `None` if the property is absent.
    ///
    /// An invalid present value returns an error rather than being treated as absent. The
    /// definition must be static so repeated accesses share a stable cache entry. Owned values
    /// and errors are cloned from the cache.
    pub fn get<T, E>(
        &self,
        property: &'static TableProperty<T, E>,
    ) -> Result<Option<T>, TablePropertyError<E>>
    where
        T: Clone + Send + Sync + 'static,
        E: Clone + Send + Sync + 'static,
    {
        self.raw_configuration
            .get(property.key)
            .map(|value| {
                self.parse_cached(
                    &ParsedPropertyKey {
                        definition: from_ref(property).addr(),
                        key: Cow::Borrowed(property.key),
                    },
                    || parse_with_context(property, value),
                )
            })
            .transpose()
    }

    /// Returns the parsed value or its defined default when the property is absent.
    ///
    /// Returns `None` if neither a value nor a default exists. Invalid present values return an
    /// error; the default is not used to recover from a parse failure. Defaults are cached on
    /// first use, and [`Self::get`] continues to report `None` for an absent stored value.
    pub fn get_or_default<T, E>(
        &self,
        property: &'static TableProperty<T, E>,
    ) -> Result<Option<T>, TablePropertyError<E>>
    where
        T: Clone + Send + Sync + 'static,
        E: Clone + Send + Sync + 'static,
    {
        self.raw_configuration
            .get(property.key)
            .map(String::as_str)
            .or(property.default)
            .map(|value| {
                self.parse_cached(
                    &ParsedPropertyKey {
                        definition: from_ref(property).addr(),
                        key: Cow::Borrowed(property.key),
                    },
                    || parse_with_context(property, value),
                )
            })
            .transpose()
    }

    /// Returns a named family member, preserving the supplied name's case.
    ///
    /// Each named member has its own cache entry for this static family definition.
    pub fn get_named<T, E>(
        &self,
        family: &'static TablePropertyFamily<T, E>,
        name: &str,
    ) -> Result<Option<T>, NamedTablePropertyError<E>>
    where
        T: Clone + Send + Sync + 'static,
        E: Clone + Send + Sync + 'static,
    {
        let key = ParsedPropertyKey {
            definition: from_ref(family).addr(),
            key: Cow::Owned(format!("{}{name}", family.prefix)),
        };
        self.raw_configuration
            .get(key.key.as_ref())
            .map(|value| {
                self.parse_cached(&key, || {
                    family
                        .parse(value)
                        .map_err(|source| NamedTablePropertyError {
                            key: key.key.to_string(),
                            value: value.clone(),
                            source,
                        })
                })
            })
            .transpose()
    }

    pub(crate) fn as_map_mut(&mut self) -> &mut HashMap<String, String> {
        self.parsed_configuration
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.unknown.take();
        &mut self.raw_configuration
    }

    fn parse_cached<R>(&self, key: &ParsedPropertyKey, parse: impl FnOnce() -> R) -> R
    where
        R: Clone + Send + Sync + 'static,
    {
        let lookup = |cache: &ParsedPropertyEntries| {
            cache
                .get(key)
                .cloned()
                .and_then(|entry| entry.downcast::<OnceLock<R>>().ok())
        };
        let entry = lookup(
            &self
                .parsed_configuration
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let entry = entry.unwrap_or_else(|| {
            let mut cache = self
                .parsed_configuration
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            lookup(&cache).unwrap_or_else(|| {
                let entry = Arc::new(OnceLock::<R>::new());
                cache.insert(key.clone(), entry.clone());
                entry
            })
        });
        // Release the map lock before parsing. The per-entry cell coordinates concurrent readers.
        entry.get_or_init(parse).clone()
    }
}

fn parse_with_context<T, E>(
    property: &'static TableProperty<T, E>,
    value: &str,
) -> Result<T, TablePropertyError<E>> {
    property.parse(value).map_err(|source| TablePropertyError {
        key: property.key,
        value: value.to_owned(),
        source,
    })
}

/// A value that is not a supported boolean literal.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("expected a boolean")]
pub struct InvalidBoolean;

/// Named CHECK constraint SQL expressions, preserved as stored.
pub static CHECK_CONSTRAINT_PROPERTY: TablePropertyFamily<String, Infallible> =
    TablePropertyFamily {
        prefix: CHECK_CONSTRAINT_PREFIX,
        parse: parse_string,
    };

/// Named feature signals. Whether a feature may be enabled is checked at the write boundary.
pub static FEATURE_SIGNAL_PROPERTY: TablePropertyFamily<(), InvalidPropertyValue> =
    TablePropertyFamily {
        prefix: SET_TABLE_FEATURE_SUPPORTED_PREFIX,
        parse: parse_feature_signal,
    };

/// Definition of `delta.appendOnly`.
pub static APPEND_ONLY_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.appendOnly", Some("false"), parse_boolean);

/// Definition of `delta.autoOptimize.autoCompact`.
pub static AUTO_COMPACT_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.autoOptimize.autoCompact", None, parse_boolean);

/// Definition of `delta.autoOptimize.optimizeWrite`.
pub static OPTIMIZE_WRITE_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.autoOptimize.optimizeWrite", None, parse_boolean);

/// Definition of `delta.checkpointInterval`.
pub static CHECKPOINT_INTERVAL_PROPERTY: TableProperty<NonZero<u64>, InvalidPropertyValue> =
    TableProperty::new("delta.checkpointInterval", None, parse_positive);

/// Definition of `delta.checkpoint.writeStatsAsJson`.
pub static CHECKPOINT_STATS_AS_JSON: TableProperty<bool, InvalidBoolean> = TableProperty::new(
    "delta.checkpoint.writeStatsAsJson",
    Some("true"),
    parse_boolean,
);

/// Definition of `delta.checkpoint.writeStatsAsStruct`.
pub static CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new(
        "delta.checkpoint.writeStatsAsStruct",
        Some("false"),
        parse_boolean,
    );

/// Definition of `delta.columnMapping.mode`.
pub static COLUMN_MAPPING_MODE_PROPERTY: TableProperty<ColumnMappingMode, InvalidPropertyValue> =
    TableProperty::new("delta.columnMapping.mode", None, parse_column_mapping_mode);

/// Definition of `delta.columnMapping.maxColumnId`.
pub static COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY: TableProperty<i64, InvalidPropertyValue> =
    TableProperty::new(
        "delta.columnMapping.maxColumnId",
        None,
        parse_nonnegative_i64,
    );

/// Definition of `delta.dataSkippingNumIndexedCols`.
pub static DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY: TableProperty<
    DataSkippingNumIndexedCols,
    InvalidPropertyValue,
> = TableProperty::new(
    "delta.dataSkippingNumIndexedCols",
    Some("32"),
    parse_indexed_columns,
);

/// Definition of `delta.dataSkippingStatsColumns`.
pub static DATA_SKIPPING_STATS_COLUMNS_PROPERTY: TableProperty<
    Vec<ColumnName>,
    InvalidPropertyValue,
> = TableProperty::new("delta.dataSkippingStatsColumns", None, parse_column_list);

/// Definition of `delta.deletedFileRetentionDuration`.
pub static DELETED_FILE_RETENTION_DURATION_PROPERTY: TableProperty<Duration, ParseIntervalError> =
    TableProperty::new(
        "delta.deletedFileRetentionDuration",
        Some("interval 1 week"),
        parse_retention_interval,
    );

/// Definition of `delta.enableChangeDataFeed`.
pub static ENABLE_CHANGE_DATA_FEED_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableChangeDataFeed", Some("false"), parse_boolean);

/// Definition of `delta.enableDeletionVectors`.
pub static ENABLE_DELETION_VECTORS_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableDeletionVectors", Some("false"), parse_boolean);

/// Definition of `delta.enableTypeWidening`.
pub static ENABLE_TYPE_WIDENING_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableTypeWidening", Some("false"), parse_boolean);

/// Definition of `delta.enableIcebergCompatV1`.
pub static ENABLE_ICEBERG_COMPAT_V1_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableIcebergCompatV1", Some("false"), parse_boolean);

/// Definition of `delta.enableIcebergCompatV2`.
pub static ENABLE_ICEBERG_COMPAT_V2_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableIcebergCompatV2", Some("false"), parse_boolean);

/// Definition of `delta.enableIcebergCompatV3`.
pub static ENABLE_ICEBERG_COMPAT_V3_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableIcebergCompatV3", Some("false"), parse_boolean);

/// Definition of `delta.enableIcebergNativeV4`.
pub static ENABLE_ICEBERG_NATIVE_V4_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableIcebergNativeV4", Some("false"), parse_boolean);

/// Definition of `delta.enableIcebergWriterCompatV1`.
pub static ENABLE_ICEBERG_WRITER_COMPAT_V1_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableIcebergWriterCompatV1", None, parse_boolean);

/// Definition of `delta.enableIcebergWriterCompatV3`.
pub static ENABLE_ICEBERG_WRITER_COMPAT_V3_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableIcebergWriterCompatV3", None, parse_boolean);

/// Definition of `delta.enableVariantShredding`.
pub static ENABLE_VARIANT_SHREDDING_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableVariantShredding", Some("false"), parse_boolean);

/// Definition of `delta.isolationLevel`.
pub static ISOLATION_LEVEL_PROPERTY: TableProperty<IsolationLevel, InvalidPropertyValue> =
    TableProperty::new("delta.isolationLevel", None, parse_isolation_level);

/// Definition of `delta.logRetentionDuration`.
pub static LOG_RETENTION: TableProperty<Duration, ParseIntervalError> = TableProperty::new(
    "delta.logRetentionDuration",
    Some("interval 30 days"),
    parse_retention_interval,
);

/// Definition of `delta.enableExpiredLogCleanup`.
pub static ENABLE_EXPIRED_LOG_CLEANUP_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableExpiredLogCleanup", None, parse_boolean);

/// Definition of `delta.randomizeFilePrefixes`.
pub static RANDOMIZE_FILE_PREFIXES_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.randomizeFilePrefixes", Some("false"), parse_boolean);

/// Definition of `delta.randomPrefixLength`.
pub static RANDOM_PREFIX_LENGTH_PROPERTY: TableProperty<NonZero<u64>, InvalidPropertyValue> =
    TableProperty::new("delta.randomPrefixLength", Some("2"), parse_positive);

/// Definition of `delta.setTransactionRetentionDuration`.
pub static SET_TRANSACTION_RETENTION_DURATION_PROPERTY: TableProperty<
    Duration,
    ParseIntervalError,
> = TableProperty::new(
    "delta.setTransactionRetentionDuration",
    None,
    parse_retention_interval,
);

/// Definition of `delta.targetFileSize`.
pub static TARGET_FILE_SIZE_PROPERTY: TableProperty<NonZero<u64>, InvalidPropertyValue> =
    TableProperty::new("delta.targetFileSize", None, parse_positive);

/// Definition of `delta.tuneFileSizesForRewrites`.
pub static TUNE_FILE_SIZES_FOR_REWRITES_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.tuneFileSizesForRewrites", None, parse_boolean);

/// Definition of `delta.checkpointPolicy`.
pub static CHECKPOINT_POLICY_PROPERTY: TableProperty<CheckpointPolicy, InvalidPropertyValue> =
    TableProperty::new("delta.checkpointPolicy", None, parse_checkpoint_policy);

/// Definition of `delta.enableRowTracking`.
pub static ENABLE_ROW_TRACKING_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.enableRowTracking", Some("false"), parse_boolean);

/// Definition of `delta.rowTracking.materializedRowIdColumnName`.
pub static MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY: TableProperty<String, Infallible> =
    TableProperty::new(
        "delta.rowTracking.materializedRowIdColumnName",
        None,
        parse_string,
    );

/// Definition of `delta.rowTracking.materializedRowCommitVersionColumnName`.
pub static MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY: TableProperty<String, Infallible> =
    TableProperty::new(
        "delta.rowTracking.materializedRowCommitVersionColumnName",
        None,
        parse_string,
    );

/// Definition of `delta.rowTrackingSuspended`.
pub static ROW_TRACKING_SUSPENDED_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new("delta.rowTrackingSuspended", Some("false"), parse_boolean);

/// Definition of `delta.parquet.format.version`.
pub static PARQUET_FORMAT_VERSION_PROPERTY: TableProperty<String, InvalidPropertyValue> =
    TableProperty::new(
        "delta.parquet.format.version",
        Some("1.0.0"),
        parse_parquet_format_version,
    );

/// Definition of `delta.parquet.compression.codec`.
pub static PARQUET_COMPRESSION_CODEC_PROPERTY: TableProperty<
    ParquetCompressionCodec,
    InvalidPropertyValue,
> = TableProperty::new(
    "delta.parquet.compression.codec",
    Some("zstd"),
    parse_compression_codec,
);

/// Definition of `delta.enableInCommitTimestamps`.
pub static ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY: TableProperty<bool, InvalidBoolean> =
    TableProperty::new(
        "delta.enableInCommitTimestamps",
        Some("false"),
        parse_boolean,
    );

/// Definition of `delta.inCommitTimestampEnablementVersion`.
pub static IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY: TableProperty<
    u64,
    InvalidPropertyValue,
> = TableProperty::new(
    "delta.inCommitTimestampEnablementVersion",
    None,
    parse_nonnegative_u64,
);

/// Definition of `delta.inCommitTimestampEnablementTimestamp`.
pub static IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY: TableProperty<
    i64,
    InvalidPropertyValue,
> = TableProperty::new(
    "delta.inCommitTimestampEnablementTimestamp",
    None,
    parse_nonnegative_i64,
);

/// Definition of `delta.fileType.writeLocation`.
pub static FILE_TYPE_WRITE_LOCATION_PROPERTY: TableProperty<String, Infallible> =
    TableProperty::new("delta.fileType.writeLocation", Some("_files"), parse_string);

/// Definition of the checkpoint-retention property used in log diagnostics.
pub static CHECKPOINT_RETENTION_PROPERTY: TableProperty<Duration, ParseIntervalError> =
    TableProperty::new(
        "delta.checkpointRetentionDuration",
        None,
        parse_retention_interval,
    );

/// A protocol-derived property; protocol compatibility is checked separately.
pub static MIN_READER_VERSION_PROPERTY: TableProperty<i32, InvalidPropertyValue> =
    TableProperty::new("delta.minReaderVersion", None, parse_protocol_version);

/// A protocol-derived property; protocol compatibility is checked separately.
pub static MIN_WRITER_VERSION_PROPERTY: TableProperty<i32, InvalidPropertyValue> =
    TableProperty::new("delta.minWriterVersion", None, parse_protocol_version);

fn parse_boolean(value: &str) -> Result<bool, InvalidBoolean> {
    parse_bool(value).ok_or(InvalidBoolean)
}

fn parse_retention_interval(value: &str) -> Result<Duration, ParseIntervalError> {
    parse_interval(value, false)
}

/// The input is invalid for a particular property value type.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("{0}")]
pub struct InvalidPropertyValue(&'static str);

fn parse_feature_signal(value: &str) -> Result<(), InvalidPropertyValue> {
    if value == SET_TABLE_FEATURE_SUPPORTED_VALUE {
        Ok(())
    } else {
        Err(InvalidPropertyValue("expected 'supported'"))
    }
}

fn parse_positive(value: &str) -> Result<NonZero<u64>, InvalidPropertyValue> {
    parse_positive_int(value).ok_or(InvalidPropertyValue("expected a positive integer"))
}

fn parse_nonnegative_i64(value: &str) -> Result<i64, InvalidPropertyValue> {
    parse_non_negative(value).ok_or(InvalidPropertyValue("expected a nonnegative integer"))
}

fn parse_nonnegative_u64(value: &str) -> Result<u64, InvalidPropertyValue> {
    parse_non_negative(value).ok_or(InvalidPropertyValue("expected a nonnegative integer"))
}

fn parse_protocol_version(value: &str) -> Result<i32, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("expected an integer protocol version"))
}

fn parse_string(value: &str) -> Result<String, Infallible> {
    Ok(value.to_owned())
}

fn parse_column_mapping_mode(value: &str) -> Result<ColumnMappingMode, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("invalid column mapping mode"))
}

fn parse_indexed_columns(value: &str) -> Result<DataSkippingNumIndexedCols, InvalidPropertyValue> {
    value
        .try_into()
        .map_err(|_| InvalidPropertyValue("invalid indexed column count"))
}

fn parse_column_list(value: &str) -> Result<Vec<ColumnName>, InvalidPropertyValue> {
    parse_column_names(value).ok_or(InvalidPropertyValue("invalid column name list"))
}

fn parse_isolation_level(value: &str) -> Result<IsolationLevel, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("invalid isolation level"))
}

fn parse_checkpoint_policy(value: &str) -> Result<CheckpointPolicy, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("invalid checkpoint policy"))
}

fn parse_compression_codec(value: &str) -> Result<ParquetCompressionCodec, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("invalid Parquet compression codec"))
}

fn parse_parquet_format_version(value: &str) -> Result<String, InvalidPropertyValue> {
    if value == "1.0.0" {
        return Ok(value.to_owned());
    }
    let mut parts = value.split('.');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some("2"), Some(minor), Some(patch), None)
            if !minor.is_empty()
                && !patch.is_empty()
                && minor.chars().all(|c| c.is_ascii_digit())
                && patch.chars().all(|c| c.is_ascii_digit()) =>
        {
            Ok(value.to_owned())
        }
        _ => Err(InvalidPropertyValue("invalid Parquet format version")),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Barrier, LazyLock};

    use ParquetCompressionCodec::{Gzip, Lz4, Lz4Raw, Snappy, Uncompressed, Zstd};
    use rstest::rstest;

    use super::super::{CHECKPOINT_WRITE_STATS_AS_JSON, LOG_RETENTION_DURATION};
    use super::*;
    use crate::Error;
    use crate::actions::Metadata;

    #[rstest]
    #[case::true_value("true", Ok(true))]
    #[case::false_value("false", Ok(false))]
    #[case::uppercase("TRUE", Err(InvalidBoolean))]
    #[case::invalid("invalid", Err(InvalidBoolean))]
    fn custom_definition_preserves_metadata_and_validates_values(
        #[case] raw: &str,
        #[case] expected: Result<bool, InvalidBoolean>,
        #[values(None, Some("true"))] default: Option<&'static str>,
    ) {
        let property = TableProperty::new("custom.boolean", default, parse_boolean);
        assert_eq!(property.key(), "custom.boolean");
        assert_eq!(property.raw_default(), default);
        assert_eq!(property.parse(raw), expected);
    }

    // Exercise every fixed definition through the same raw-map API, including read-only keys.
    #[test]
    fn all_known_definitions_parse_only_their_own_entry() {
        assert_definition(
            &APPEND_ONLY_PROPERTY,
            "delta.appendOnly",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &AUTO_COMPACT_PROPERTY,
            "delta.autoOptimize.autoCompact",
            "true",
            Some("TRUE"),
            false,
        );
        assert_definition(
            &OPTIMIZE_WRITE_PROPERTY,
            "delta.autoOptimize.optimizeWrite",
            "true",
            Some("TRUE"),
            false,
        );
        assert_definition(
            &CHECKPOINT_INTERVAL_PROPERTY,
            "delta.checkpointInterval",
            "7",
            Some("0"),
            false,
        );
        assert_definition(
            &CHECKPOINT_STATS_AS_JSON,
            "delta.checkpoint.writeStatsAsJson",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY,
            "delta.checkpoint.writeStatsAsStruct",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &COLUMN_MAPPING_MODE_PROPERTY,
            "delta.columnMapping.mode",
            "name",
            Some("bogus"),
            false,
        );
        assert_definition(
            &COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY,
            "delta.columnMapping.maxColumnId",
            "0",
            Some("-1"),
            false,
        );
        assert_definition(
            &DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY,
            "delta.dataSkippingNumIndexedCols",
            "-1",
            Some("-2"),
            true,
        );
        assert_definition(
            &DATA_SKIPPING_STATS_COLUMNS_PROPERTY,
            "delta.dataSkippingStatsColumns",
            "a,b",
            Some("`unterminated"),
            false,
        );
        assert_definition(
            &DELETED_FILE_RETENTION_DURATION_PROPERTY,
            "delta.deletedFileRetentionDuration",
            "interval 7 days",
            Some("1000 nanoseconds"),
            true,
        );
        assert_definition(
            &ENABLE_CHANGE_DATA_FEED_PROPERTY,
            "delta.enableChangeDataFeed",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &ENABLE_DELETION_VECTORS_PROPERTY,
            "delta.enableDeletionVectors",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &ENABLE_TYPE_WIDENING_PROPERTY,
            "delta.enableTypeWidening",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &ENABLE_ICEBERG_COMPAT_V1_PROPERTY,
            "delta.enableIcebergCompatV1",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &ENABLE_ICEBERG_COMPAT_V2_PROPERTY,
            "delta.enableIcebergCompatV2",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &ENABLE_ICEBERG_COMPAT_V3_PROPERTY,
            "delta.enableIcebergCompatV3",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &ENABLE_ICEBERG_NATIVE_V4_PROPERTY,
            "delta.enableIcebergNativeV4",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &ENABLE_ICEBERG_WRITER_COMPAT_V1_PROPERTY,
            "delta.enableIcebergWriterCompatV1",
            "true",
            Some("TRUE"),
            false,
        );
        assert_definition(
            &ENABLE_ICEBERG_WRITER_COMPAT_V3_PROPERTY,
            "delta.enableIcebergWriterCompatV3",
            "true",
            Some("TRUE"),
            false,
        );
        assert_definition(
            &ENABLE_VARIANT_SHREDDING_PROPERTY,
            "delta.enableVariantShredding",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &ISOLATION_LEVEL_PROPERTY,
            "delta.isolationLevel",
            "Serializable",
            Some("bogus"),
            false,
        );
        assert_definition(
            &LOG_RETENTION,
            "delta.logRetentionDuration",
            "interval 7 days",
            Some("1000 nanoseconds"),
            true,
        );
        assert_definition(
            &ENABLE_EXPIRED_LOG_CLEANUP_PROPERTY,
            "delta.enableExpiredLogCleanup",
            "true",
            Some("TRUE"),
            false,
        );
        assert_definition(
            &RANDOMIZE_FILE_PREFIXES_PROPERTY,
            "delta.randomizeFilePrefixes",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &RANDOM_PREFIX_LENGTH_PROPERTY,
            "delta.randomPrefixLength",
            "7",
            Some("0"),
            true,
        );
        assert_definition(
            &SET_TRANSACTION_RETENTION_DURATION_PROPERTY,
            "delta.setTransactionRetentionDuration",
            "interval 7 days",
            Some("1000 nanoseconds"),
            false,
        );
        assert_definition(
            &TARGET_FILE_SIZE_PROPERTY,
            "delta.targetFileSize",
            "7",
            Some("0"),
            false,
        );
        assert_definition(
            &TUNE_FILE_SIZES_FOR_REWRITES_PROPERTY,
            "delta.tuneFileSizesForRewrites",
            "true",
            Some("TRUE"),
            false,
        );
        assert_definition(
            &CHECKPOINT_POLICY_PROPERTY,
            "delta.checkpointPolicy",
            "classic",
            Some("bogus"),
            false,
        );
        assert_definition(
            &ENABLE_ROW_TRACKING_PROPERTY,
            "delta.enableRowTracking",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY,
            "delta.rowTracking.materializedRowIdColumnName",
            "value",
            None,
            false,
        );
        assert_definition(
            &MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY,
            "delta.rowTracking.materializedRowCommitVersionColumnName",
            "value",
            None,
            false,
        );
        assert_definition(
            &ROW_TRACKING_SUSPENDED_PROPERTY,
            "delta.rowTrackingSuspended",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &PARQUET_FORMAT_VERSION_PROPERTY,
            "delta.parquet.format.version",
            "2.12.0",
            Some("3.0.0"),
            true,
        );
        assert_definition(
            &PARQUET_COMPRESSION_CODEC_PROPERTY,
            "delta.parquet.compression.codec",
            "none",
            Some("bogus"),
            true,
        );
        assert_definition(
            &ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY,
            "delta.enableInCommitTimestamps",
            "true",
            Some("TRUE"),
            true,
        );
        assert_definition(
            &IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY,
            "delta.inCommitTimestampEnablementVersion",
            "0",
            Some("-1"),
            false,
        );
        assert_definition(
            &IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY,
            "delta.inCommitTimestampEnablementTimestamp",
            "0",
            Some("-1"),
            false,
        );
        assert_definition(
            &FILE_TYPE_WRITE_LOCATION_PROPERTY,
            "delta.fileType.writeLocation",
            "value",
            None,
            true,
        );
        assert_definition(
            &CHECKPOINT_RETENTION_PROPERTY,
            "delta.checkpointRetentionDuration",
            "interval 7 days",
            Some("1000 nanoseconds"),
            false,
        );
        assert_definition(
            &MIN_READER_VERSION_PROPERTY,
            "delta.minReaderVersion",
            "1",
            Some("x"),
            false,
        );
        assert_definition(
            &MIN_WRITER_VERSION_PROPERTY,
            "delta.minWriterVersion",
            "2",
            Some("x"),
            false,
        );
    }

    fn assert_definition<
        T: std::fmt::Debug + Clone + Send + Sync + 'static,
        E: std::fmt::Debug + Clone + Send + Sync + 'static,
    >(
        property: &'static TableProperty<T, E>,
        key: &str,
        valid: &str,
        invalid: Option<&str>,
        has_default: bool,
    ) {
        if key != "delta.minReaderVersion" && key != "delta.minWriterVersion" {
            assert!(is_known_stored_property(key), "unclassified key: {key}");
        }
        let empty = HashMap::new();
        let properties = TableProperties::new(empty.clone());
        assert!(properties.get(property).unwrap().is_none(), "{key}");
        assert_eq!(
            properties.get_or_default(property).unwrap().is_some(),
            has_default,
            "{key}"
        );
        let map = HashMap::from([(key.to_owned(), valid.to_owned())]);
        assert!(
            TableProperties::new(map.clone())
                .get(property)
                .unwrap()
                .is_some(),
            "{key}"
        );
        if let Some(invalid) = invalid {
            let map = HashMap::from([(key.to_owned(), invalid.to_owned())]);
            let error = TableProperties::new(map.clone())
                .get_or_default(property)
                .unwrap_err();
            assert_eq!(error.key, key);
            assert_eq!(error.value, invalid);
        }
    }

    #[rstest]
    #[case::quoted_parent("`user.info`.name", vec![ColumnName::new(["user.info", "name"])])]
    #[case::nested_columns("id,user.age", vec![ColumnName::new(["id"]), ColumnName::new(["user", "age"])])]
    fn stats_column_names_preserve_path_segments(
        #[case] raw: &str,
        #[case] expected: Vec<ColumnName>,
    ) {
        let configuration: HashMap<String, String> = HashMap::from([(
            DATA_SKIPPING_STATS_COLUMNS_PROPERTY.key().to_owned(),
            raw.to_owned(),
        )]);
        assert_eq!(
            TableProperties::new(configuration.clone())
                .get(&DATA_SKIPPING_STATS_COLUMNS_PROPERTY)
                .unwrap(),
            Some(expected)
        );
    }

    #[test]
    fn named_constraint_and_feature_signal_properties_keep_their_names_and_values() {
        // GIVEN: named constraints and feature signals include one malformed signal.
        let map = HashMap::from([
            ("delta.constraints.Positive".into(), "x > 0".into()),
            ("delta.constraints.".into(), "true".into()),
            ("delta.feature.deletionVectors".into(), "supported".into()),
            ("delta.feature.rowTracking".into(), "enabled".into()),
        ]);
        let properties = TableProperties::from(map);

        // WHEN: members are requested with their stored names and original casing.
        assert_eq!(
            properties
                .get_named(&CHECK_CONSTRAINT_PROPERTY, "Positive")
                .unwrap()
                .as_deref(),
            Some("x > 0")
        );
        assert_eq!(
            properties
                .get_named(&CHECK_CONSTRAINT_PROPERTY, "")
                .unwrap()
                .as_deref(),
            Some("true")
        );
        assert_eq!(
            properties
                .get_named(&CHECK_CONSTRAINT_PROPERTY, "positive")
                .unwrap(),
            None
        );
        assert_eq!(
            properties
                .get_named(&FEATURE_SIGNAL_PROPERTY, "deletionVectors")
                .unwrap(),
            Some(())
        );
        // THEN: the malformed signal reports its full key and original value.
        let error = properties
            .get_named(&FEATURE_SIGNAL_PROPERTY, "rowTracking")
            .unwrap_err();
        assert_eq!(error.key, "delta.feature.rowTracking");
        assert_eq!(error.value, "enabled");

        // WHEN: the error propagates through the public error type.
        let error: Error = error.into();

        // THEN: the diagnostic retains the key, original value, and parser's reason.
        let message = error.to_string();
        assert!(message.contains("delta.feature.rowTracking"), "{message}");
        assert!(message.contains("enabled"), "{message}");
        assert!(message.contains("expected 'supported'"), "{message}");
    }

    #[test]
    fn typed_defaults_match_existing_effective_values_without_inventing_transaction_retention() {
        let map = HashMap::new();
        let properties = TableProperties::new(map.clone());
        assert_eq!(
            properties
                .get_or_default(&ENABLE_CHANGE_DATA_FEED_PROPERTY)
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            properties
                .get_or_default(&CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY)
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            properties
                .get_or_default(&RANDOMIZE_FILE_PREFIXES_PROPERTY)
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            properties
                .get_or_default(&RANDOM_PREFIX_LENGTH_PROPERTY)
                .unwrap()
                .map(NonZero::get),
            Some(2)
        );
        assert_eq!(
            properties
                .get_or_default(&DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY)
                .unwrap(),
            Some(DataSkippingNumIndexedCols::NumColumns(32))
        );
        assert_eq!(
            properties
                .get_or_default(&DELETED_FILE_RETENTION_DURATION_PROPERTY)
                .unwrap(),
            Some(Duration::from_secs(7 * 86_400))
        );
        assert_eq!(
            properties
                .get_or_default(&PARQUET_COMPRESSION_CODEC_PROPERTY)
                .unwrap(),
            Some(ParquetCompressionCodec::Zstd)
        );
        assert_eq!(
            properties
                .get_or_default(&PARQUET_FORMAT_VERSION_PROPERTY)
                .unwrap()
                .as_deref(),
            Some("1.0.0")
        );
        assert_eq!(
            properties
                .get_or_default(&FILE_TYPE_WRITE_LOCATION_PROPERTY)
                .unwrap()
                .as_deref(),
            Some("_files")
        );
        assert_eq!(
            properties
                .get_or_default(&SET_TRANSACTION_RETENTION_DURATION_PROPERTY)
                .unwrap(),
            None
        );
    }

    #[test]
    fn invalid_parquet_version_is_preserved_and_errors_on_access() {
        let map = HashMap::from([("delta.parquet.format.version".into(), "3.0.0".into())]);
        let properties = TableProperties::new(map.clone());
        let error = properties
            .get(&PARQUET_FORMAT_VERSION_PROPERTY)
            .unwrap_err();
        assert_eq!(error.key, PARQUET_FORMAT_VERSION_PROPERTY.key());
        assert_eq!(error.value, "3.0.0");
        assert_eq!(properties.as_map(), &map);
        assert!(properties.unknown_properties().is_empty());
    }

    #[rstest]
    #[case(None, None, Some(true))]
    #[case(Some("true"), Some(true), Some(true))]
    #[case(Some("false"), Some(false), Some(false))]
    fn boolean_access_and_default(
        #[case] raw: Option<&str>,
        #[case] expected: Option<bool>,
        #[case] resolved: Option<bool>,
    ) {
        let mut map = HashMap::new();
        if let Some(raw) = raw {
            map.insert(CHECKPOINT_WRITE_STATS_AS_JSON.into(), raw.into());
        }
        let properties = TableProperties::new(map.clone());
        assert_eq!(properties.get(&CHECKPOINT_STATS_AS_JSON).unwrap(), expected);
        assert_eq!(
            properties
                .get_or_default(&CHECKPOINT_STATS_AS_JSON)
                .unwrap(),
            resolved
        );
    }

    #[rstest]
    #[case(None, None)]
    #[case(Some("true"), Some(true))]
    #[case(Some("false"), Some(false))]
    fn custom_property_without_default(#[case] raw: Option<&str>, #[case] expected: Option<bool>) {
        static PROPERTY: LazyLock<TableProperty<bool, InvalidBoolean>> =
            LazyLock::new(|| TableProperty::new("custom.boolean", None, parse_boolean));
        let property = LazyLock::force(&PROPERTY);
        let map = raw
            .map(|value| ("custom.boolean".into(), value.into()))
            .into_iter()
            .collect();
        let properties = TableProperties::new(map);

        assert_eq!(properties.get(property).unwrap(), expected);
        assert_eq!(properties.get_or_default(property).unwrap(), expected);
    }

    #[test]
    fn access_preserves_invalid_and_unknown_values_without_parsing_them() {
        // GIVEN: a valid boolean beside an invalid retention interval and an unknown key.
        let map = HashMap::from([
            (CHECKPOINT_WRITE_STATS_AS_JSON.into(), "false".into()),
            (
                LOG_RETENTION_DURATION.into(),
                "interval 1000 nanoseconds".into(),
            ),
            ("custom.property".into(), "raw value".into()),
        ]);
        let properties = TableProperties::new(map.clone());

        // WHEN: only the boolean is requested.
        assert_eq!(
            properties.get(&CHECKPOINT_STATS_AS_JSON).unwrap(),
            Some(false)
        );

        // THEN: unrelated values are untouched, and requesting the invalid interval reports why.
        assert_eq!(map["custom.property"], "raw value");
        let err = properties.get_or_default(&LOG_RETENTION).unwrap_err();
        assert_eq!(err.key, LOG_RETENTION_DURATION);
        assert_eq!(err.value, "interval 1000 nanoseconds");
        assert_eq!(
            err.source,
            ParseIntervalError::UnknownUnit("nanoseconds".into())
        );
        assert_eq!(map[LOG_RETENTION_DURATION], "interval 1000 nanoseconds");
    }

    #[test]
    fn unknown_properties_are_classified_by_key_without_parsing_values() {
        let configuration: HashMap<String, String> = HashMap::from([
            (LOG_RETENTION_DURATION.into(), "invalid interval".into()),
            ("delta.appendOnly".into(), "invalid boolean".into()),
            ("delta.constraints.MyRule".into(), "x > 0".into()),
            ("delta.feature.rowTracking".into(), "invalid signal".into()),
            ("delta.feature.".into(), "empty name".into()),
            ("custom.key".into(), "custom value".into()),
        ]);

        let properties = TableProperties::new(configuration.clone());
        assert_eq!(
            properties.unknown_properties(),
            &HashMap::from([
                ("delta.feature.rowTracking".into(), "invalid signal".into()),
                ("delta.feature.".into(), "empty name".into()),
                ("custom.key".into(), "custom value".into()),
            ])
        );
        assert!(
            TableProperties::new(configuration.clone())
                .get(&LOG_RETENTION)
                .is_err()
        );
    }

    #[test]
    fn full_audit_validates_known_values_and_ignores_unknown_values() {
        let mut configuration = HashMap::from([
            ("delta.appendOnly".into(), "true".into()),
            ("custom.key".into(), "arbitrary".into()),
        ]);
        TableProperties::new(configuration.clone())
            .validate_known()
            .unwrap();

        configuration.insert(LOG_RETENTION_DURATION.into(), "invalid".into());
        let error = TableProperties::new(configuration.clone())
            .validate_known()
            .unwrap_err();
        assert!(
            error.to_string().contains(LOG_RETENTION_DURATION),
            "{error}"
        );
        assert!(error.to_string().contains("invalid"), "{error}");
    }

    #[rstest]
    #[case("interval 1 day 2 hours", Some(Duration::from_secs(26 * 60 * 60)))]
    #[case("interval 1000 nanoseconds", None)]
    #[case("interval 1 microsecond -1000 nanoseconds", None)]
    #[case("interval 1 day junk", None)]
    fn strict_retention_parser(#[case] raw: &str, #[case] expected: Option<Duration>) {
        let map = HashMap::from([(LOG_RETENTION_DURATION.into(), raw.into())]);
        let result = TableProperties::new(map.clone()).get(&LOG_RETENTION);
        match expected {
            Some(duration) => assert_eq!(result.unwrap(), Some(duration)),
            None => assert_eq!(result.unwrap_err().value, raw),
        }
    }

    #[test]
    fn invalid_boolean_is_not_replaced_by_default() {
        let map = HashMap::from([(CHECKPOINT_WRITE_STATS_AS_JSON.into(), "invalid".into())]);
        let err = TableProperties::new(map.clone())
            .get_or_default(&CHECKPOINT_STATS_AS_JSON)
            .unwrap_err();
        assert_eq!(err.key, CHECKPOINT_WRITE_STATS_AS_JSON);
        assert_eq!(err.value, "invalid");
        assert_eq!(err.source, InvalidBoolean);
    }

    #[test]
    fn retention_default_applies_only_when_absent() {
        let map = HashMap::new();
        let properties = TableProperties::new(map.clone());
        assert_eq!(properties.get(&LOG_RETENTION).unwrap(), None);
        assert_eq!(
            properties.get_or_default(&LOG_RETENTION).unwrap(),
            Some(Duration::from_secs(30 * 24 * 60 * 60))
        );
    }

    #[rstest]
    #[case::compound("interval 40 days 1 hour", Some(Duration::from_secs(40 * 86_400 + 3_600)))]
    #[case::signed("interval 8 days -1 hour", Some(Duration::from_secs(8 * 86_400 - 3_600)))]
    #[case::prefixless("2 weeks", Some(Duration::from_secs(14 * 86_400)))]
    #[case::nanoseconds("interval 5 nanoseconds", None)]
    #[case::compound_nanoseconds("interval 1 day 1 nanosecond", None)]
    #[case::signed_nanoseconds("1 microsecond -999 nanoseconds", None)]
    #[case::uppercase_nanoseconds("INTERVAL 5 NANOSECONDS", None)]
    #[case::fractional_seconds("interval 0.0000011 seconds", Some(Duration::from_micros(1)))]
    #[case::large_weeks("interval 100000000 weeks", Some(Duration::from_secs(700_000_000 * 86_400)))]
    fn retention_properties_use_strict_interval_parser(
        #[case] input: &str,
        #[case] expected: Option<Duration>,
        #[values(
            &DELETED_FILE_RETENTION_DURATION_PROPERTY,
            &LOG_RETENTION,
            &SET_TRANSACTION_RETENTION_DURATION_PROPERTY,
            &CHECKPOINT_RETENTION_PROPERTY,
        )]
        property: &'static TableProperty<Duration, ParseIntervalError>,
    ) {
        // GIVEN: one stored retention property, without eagerly parsing its value.
        let configuration: HashMap<String, String> =
            HashMap::from([(property.key().to_owned(), input.to_owned())]);
        let properties = TableProperties::new(configuration.clone());

        // WHEN: the property's typed value is requested.
        let result = properties.get(property);

        // THEN: fixed intervals parse, while explicit nanosecond units fail without losing the
        // value.
        match expected {
            Some(duration) => assert_eq!(result.unwrap(), Some(duration)),
            None => {
                let error = result.unwrap_err();
                assert_eq!(error.key, property.key());
                assert_eq!(error.value, input);
                assert!(matches!(error.source, ParseIntervalError::UnknownUnit(_)));
                assert!(properties.validate_known().is_err());
            }
        }
        assert_eq!(properties.as_map(), &configuration);
        assert!(properties.unknown_properties().is_empty());
    }

    #[rstest]
    #[case("uncompressed", Uncompressed)]
    #[case("UNCOMPRESSED", Uncompressed)]
    #[case("UnCoMpReSsEd", Uncompressed)]
    #[case("none", Uncompressed)]
    #[case("NONE", Uncompressed)]
    #[case("nOnE", Uncompressed)]
    #[case("snappy", Snappy)]
    #[case("SNAPPY", Snappy)]
    #[case("sNaPpY", Snappy)]
    #[case("gzip", Gzip)]
    #[case("GZIP", Gzip)]
    #[case("gZiP", Gzip)]
    #[case("lz4", Lz4)]
    #[case("LZ4", Lz4)]
    #[case("lZ4", Lz4)]
    #[case("lz4_raw", Lz4Raw)]
    #[case("LZ4_RAW", Lz4Raw)]
    #[case("Lz4_Raw", Lz4Raw)]
    #[case("zstd", Zstd)]
    #[case("ZSTD", Zstd)]
    #[case("zStD", Zstd)]
    fn compression_codec_accepts_all_variants_case_insensitively(
        #[case] input: &str,
        #[case] expected: ParquetCompressionCodec,
    ) {
        let configuration: HashMap<String, String> = HashMap::from([(
            PARQUET_COMPRESSION_CODEC_PROPERTY.key().to_owned(),
            input.to_owned(),
        )]);
        let properties = TableProperties::new(configuration.clone());
        assert_eq!(
            properties.get(&PARQUET_COMPRESSION_CODEC_PROPERTY).unwrap(),
            Some(expected)
        );
        assert!(properties.unknown_properties().is_empty());
    }

    #[rstest]
    fn unsupported_compression_codec_is_preserved_and_errors_on_access(
        #[values("brotli", "BROTLI", "lzo", "LZO", "foobar")] codec: &str,
    ) {
        let configuration: HashMap<String, String> = HashMap::from([(
            PARQUET_COMPRESSION_CODEC_PROPERTY.key().to_owned(),
            codec.to_owned(),
        )]);
        let properties = TableProperties::new(configuration.clone());
        let error = properties
            .get(&PARQUET_COMPRESSION_CODEC_PROPERTY)
            .unwrap_err();
        assert_eq!(error.key, PARQUET_COMPRESSION_CODEC_PROPERTY.key());
        assert_eq!(error.value, codec);
        assert!(
            properties
                .get_or_default(&PARQUET_COMPRESSION_CODEC_PROPERTY)
                .is_err()
        );
        assert_eq!(properties.as_map(), &configuration);
        assert!(properties.unknown_properties().is_empty());
    }

    #[rstest]
    #[case(Zstd, "zstd")]
    #[case(Uncompressed, "uncompressed")]
    #[case(Snappy, "snappy")]
    #[case(Gzip, "gzip")]
    #[case(Lz4, "lz4")]
    #[case(Lz4Raw, "lz4_raw")]
    fn compression_codec_round_trips_to_canonical_protocol_string(
        #[case] codec: ParquetCompressionCodec,
        #[case] expected: &str,
    ) {
        assert_eq!(codec.to_string(), expected);
        assert_eq!(<&'static str>::from(codec), expected);
        assert_eq!(
            PARQUET_COMPRESSION_CODEC_PROPERTY.parse(expected).unwrap(),
            codec
        );
    }

    #[rstest]
    #[case::absent(None, Zstd)]
    #[case::present(Some("snappy"), Snappy)]
    fn compression_codec_default_applies_only_when_absent(
        #[case] raw: Option<&str>,
        #[case] expected: ParquetCompressionCodec,
    ) {
        let configuration: HashMap<String, String> = raw
            .into_iter()
            .map(|value| {
                (
                    PARQUET_COMPRESSION_CODEC_PROPERTY.key().to_owned(),
                    value.to_owned(),
                )
            })
            .collect();
        let properties = TableProperties::new(configuration.clone());
        assert_eq!(
            properties
                .get_or_default(&PARQUET_COMPRESSION_CODEC_PROPERTY)
                .unwrap(),
            Some(expected)
        );
    }

    #[rstest]
    #[case::pascal_case_serializable("Serializable", Some(IsolationLevel::Serializable))]
    #[case::uppercase_serializable("SERIALIZABLE", Some(IsolationLevel::Serializable))]
    #[case::pascal_case_write_serializable(
        "WriteSerializable",
        Some(IsolationLevel::WriteSerializable)
    )]
    #[case::lowercase_write_serializable(
        "writeserializable",
        Some(IsolationLevel::WriteSerializable)
    )]
    #[case::pascal_case_snapshot_isolation(
        "SnapshotIsolation",
        Some(IsolationLevel::SnapshotIsolation)
    )]
    #[case::misspelled("Serializabel", None)]
    #[case::snake_case("write_serializable", None)]
    #[case::padded(" Serializable", None)]
    fn isolation_level_ignores_only_letter_case(
        #[case] value: &str,
        #[case] expected: Option<IsolationLevel>,
    ) {
        let configuration: HashMap<String, String> =
            HashMap::from([(ISOLATION_LEVEL_PROPERTY.key().to_owned(), value.to_owned())]);
        let properties = TableProperties::new(configuration.clone());
        match expected {
            Some(level) => assert_eq!(
                properties.get(&ISOLATION_LEVEL_PROPERTY).unwrap(),
                Some(level)
            ),
            None => {
                let error = properties.get(&ISOLATION_LEVEL_PROPERTY).unwrap_err();
                assert_eq!(error.key, ISOLATION_LEVEL_PROPERTY.key());
                assert_eq!(error.value, value);
            }
        }
        assert_eq!(properties.as_map(), &configuration);
        assert!(properties.unknown_properties().is_empty());
    }

    #[rstest]
    #[case::stored(Some("0:9"), Some(9), 0)]
    #[case::invalid(Some("1:invalid"), None, 1)]
    #[case::default(None, Some(7), 2)]
    fn repeated_access_caches_parsed_values_errors_and_defaults(
        #[case] raw: Option<&str>,
        #[case] expected: Option<u64>,
        #[case] counter: usize,
    ) {
        static PARSES: [AtomicUsize; 3] = [const { AtomicUsize::new(0) }; 3];
        fn parse_counted(raw: &str) -> Result<u64, InvalidPropertyValue> {
            let (counter, value) = raw.split_once(':').unwrap();
            PARSES[counter.parse::<usize>().unwrap()].fetch_add(1, Ordering::SeqCst);
            parse_nonnegative_u64(value)
        }
        static PROPERTY: TableProperty<u64, InvalidPropertyValue> =
            TableProperty::new("custom.counted", Some("2:7"), parse_counted);

        // GIVEN: each case has an independent counter, including the property's raw default.
        let configuration = raw
            .into_iter()
            .map(|value| (PROPERTY.key().to_owned(), value.to_owned()))
            .collect();
        let properties = TableProperties::new(configuration);
        assert_eq!(PARSES[counter].load(Ordering::SeqCst), 0);

        // WHEN: the same property is accessed repeatedly, with and without its default.
        for _ in 0..2 {
            let stored = properties.get(&PROPERTY);
            let resolved = properties.get_or_default(&PROPERTY);

            // THEN: invalid values remain errors; an absent stored value remains absent.
            match (raw, expected) {
                (None, Some(value)) => {
                    assert_eq!(stored.unwrap(), None);
                    assert_eq!(resolved.unwrap(), Some(value));
                }
                (Some(_), Some(value)) => {
                    assert_eq!(stored.unwrap(), Some(value));
                    assert_eq!(resolved.unwrap(), Some(value));
                }
                (Some(raw), None) => {
                    for error in [stored.unwrap_err(), resolved.unwrap_err()] {
                        assert_eq!(error.key, PROPERTY.key());
                        assert_eq!(error.value, raw);
                    }
                }
                (None, None) => unreachable!(),
            }
        }
        assert_eq!(PARSES[counter].load(Ordering::SeqCst), 1);
    }

    #[test]
    fn concurrent_access_parses_one_property_once() {
        static PARSES: AtomicUsize = AtomicUsize::new(0);
        fn parse_counted(raw: &str) -> Result<bool, InvalidBoolean> {
            PARSES.fetch_add(1, Ordering::SeqCst);
            parse_boolean(raw)
        }
        static PROPERTY: TableProperty<bool, InvalidBoolean> =
            TableProperty::new("custom.concurrent", None, parse_counted);

        // GIVEN: readers sharing an immutable property collection and an uninitialized cache.
        let properties = TableProperties::new(HashMap::from([(
            PROPERTY.key().to_owned(),
            "true".to_owned(),
        )]));
        let barrier = Barrier::new(8);

        // WHEN: all readers request the same property concurrently.
        std::thread::scope(|scope| {
            let readers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        properties.get(&PROPERTY).unwrap()
                    })
                })
                .collect();

            // THEN: all readers get the value from one parser invocation.
            for reader in readers {
                assert_eq!(reader.join().unwrap(), Some(true));
            }
        });
        assert_eq!(PARSES.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn cache_identity_distinguishes_definitions_with_the_same_key() {
        fn parse_inverted(raw: &str) -> Result<bool, InvalidBoolean> {
            parse_boolean(raw).map(|value| !value)
        }
        static BOOLEAN: TableProperty<bool, InvalidBoolean> =
            TableProperty::new("custom.shared", None, parse_boolean);
        static INVERTED: TableProperty<bool, InvalidBoolean> =
            TableProperty::new("custom.shared", None, parse_inverted);
        static STRING: TableProperty<String, Infallible> =
            TableProperty::new("custom.shared", None, parse_string);

        // GIVEN: definitions sharing a key but using different parsers or result types.
        let properties = TableProperties::new(HashMap::from([(
            BOOLEAN.key().to_owned(),
            "true".to_owned(),
        )]));

        for _ in 0..2 {
            // WHEN: reads using the different definitions are interleaved.
            let boolean = properties.get(&BOOLEAN).unwrap();
            let inverted = properties.get(&INVERTED).unwrap();
            let string = properties.get(&STRING).unwrap();

            // THEN: each definition retains its own result.
            assert_eq!(boolean, Some(true));
            assert_eq!(inverted, Some(false));
            assert_eq!(string.as_deref(), Some("true"));
        }
    }

    #[test]
    fn metadata_updates_invalidate_caches_without_changing_the_source() {
        // GIVEN: shared metadata with initialized value and unknown-property caches.
        let original = Metadata::default()
            .with_configuration_entry(APPEND_ONLY_PROPERTY.key(), "true")
            .with_configuration_entry("custom.key", "raw");
        assert_eq!(
            original
                .table_properties()
                .get(&APPEND_ONLY_PROPERTY)
                .unwrap(),
            Some(true)
        );
        let unknown = original.table_properties().unknown_properties();
        let cloned = original.clone();
        assert!(std::ptr::eq(
            original.table_properties(),
            cloned.table_properties()
        ));
        assert!(std::ptr::eq(
            unknown,
            cloned.table_properties().unknown_properties()
        ));

        // WHEN: a clone changes a cached property and adds an unknown entry.
        let changed = cloned
            .with_configuration_entry(APPEND_ONLY_PROPERTY.key(), "invalid")
            .with_configuration_entry("custom.new", "new raw");

        // THEN: the changed version reports the new error and unknown set; the source stays valid.
        assert_eq!(
            changed
                .table_properties()
                .get(&APPEND_ONLY_PROPERTY)
                .unwrap_err()
                .value,
            "invalid"
        );
        assert!(
            changed
                .table_properties()
                .unknown_properties()
                .contains_key("custom.new")
        );
        assert_eq!(
            original
                .table_properties()
                .get(&APPEND_ONLY_PROPERTY)
                .unwrap(),
            Some(true)
        );
        assert!(
            !original
                .table_properties()
                .unknown_properties()
                .contains_key("custom.new")
        );

        // WHEN: removing the invalid property creates another metadata version.
        let removed =
            changed.with_configuration_keys_unset([APPEND_ONLY_PROPERTY.key(), "custom.new"]);

        // THEN: stored access observes absence and defaulted access resolves the defined default.
        assert_eq!(
            removed
                .table_properties()
                .get(&APPEND_ONLY_PROPERTY)
                .unwrap(),
            None
        );
        assert_eq!(
            removed
                .table_properties()
                .get_or_default(&APPEND_ONLY_PROPERTY)
                .unwrap(),
            Some(false)
        );
        assert!(
            !removed
                .table_properties()
                .unknown_properties()
                .contains_key("custom.new")
        );
    }

    #[test]
    fn metadata_serialization_preserves_raw_values_after_cached_access() {
        // GIVEN: metadata with an alias, a malformed known value, and an unknown property.
        let metadata = Metadata::default()
            .with_configuration_entry(PARQUET_COMPRESSION_CODEC_PROPERTY.key(), "NONE")
            .with_configuration_entry(LOG_RETENTION.key(), "broken interval")
            .with_configuration_entry("custom.key", "raw value");
        let properties = metadata.table_properties();
        assert_eq!(
            properties.get(&PARQUET_COMPRESSION_CODEC_PROPERTY).unwrap(),
            Some(Uncompressed)
        );
        assert!(properties.get(&LOG_RETENTION).is_err());
        properties.unknown_properties();

        // WHEN: the populated caches cross the JSON and scalar metadata boundaries.
        let json = serde_json::to_value(&metadata).unwrap();
        assert_eq!(
            json["configuration"],
            serde_json::to_value(properties.as_map()).unwrap()
        );
        let json_roundtrip: Metadata = serde_json::from_value(json).unwrap();
        let scalar_roundtrip = Metadata::try_from(Scalar::from(metadata.clone())).unwrap();

        // THEN: serialization retains the exact raw map and reconstructed metadata can parse
        // lazily.
        for decoded in [json_roundtrip, scalar_roundtrip] {
            assert_eq!(decoded.configuration(), metadata.configuration());
            assert_eq!(
                decoded
                    .table_properties()
                    .get(&PARQUET_COMPRESSION_CODEC_PROPERTY)
                    .unwrap(),
                Some(Uncompressed)
            );
            assert_eq!(
                decoded
                    .table_properties()
                    .get(&LOG_RETENTION)
                    .unwrap_err()
                    .value,
                "broken interval"
            );
        }
    }
}
