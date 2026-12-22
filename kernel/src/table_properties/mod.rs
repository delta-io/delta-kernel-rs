//! Delta Table properties. Note this module implements per-table configuration which governs how
//! table-level capabilities/properties are configured (turned on/off etc.). This is orthogonal to
//! protocol-level 'table features' which enable or disable reader/writer features (which then
//! usually must be enabled/configured by table properties).
//!
//! For example (from delta's protocol.md): A feature being supported does not imply that it is
//! active. For example, a table may have the `appendOnly` feature listed in writerFeatures, but it
//! does not have a table property delta.appendOnly that is set to `true`. In such a case the table
//! is not append-only, and writers are allowed to change, remove, and rearrange data. However,
//! writers must know that the table property delta.appendOnly should be checked before writing the
//! table.

use std::collections::HashMap;
use std::num::NonZero;
use std::time::Duration;

use strum::{Display, EnumString, IntoStaticStr};

use crate::expressions::ColumnName;
use crate::table_features::ColumnMappingMode;
use crate::{KernelError, Version};

mod catalog;
#[allow(
    dead_code,
    reason = "the property collection is independent of metadata integration"
)]
mod collection;
mod config;
mod definition;
mod deserialize;
mod interval;
pub use catalog::{
    APPEND_ONLY_PROPERTY, AUTO_COMPACT_PROPERTY, CHECKPOINT_INTERVAL_PROPERTY,
    CHECKPOINT_POLICY_PROPERTY, CHECKPOINT_RETENTION_DURATION_PROPERTY,
    CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY, CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY,
    COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY, COLUMN_MAPPING_MODE_PROPERTY,
    DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY, DATA_SKIPPING_STATS_COLUMNS_PROPERTY,
    DELETED_FILE_RETENTION_DURATION_PROPERTY, ENABLE_CHANGE_DATA_FEED_PROPERTY,
    ENABLE_DELETION_VECTORS_PROPERTY, ENABLE_EXPIRED_LOG_CLEANUP_PROPERTY,
    ENABLE_ICEBERG_COMPAT_V1_PROPERTY, ENABLE_ICEBERG_COMPAT_V2_PROPERTY,
    ENABLE_ICEBERG_COMPAT_V3_PROPERTY, ENABLE_ICEBERG_NATIVE_V4_PROPERTY,
    ENABLE_ICEBERG_WRITER_COMPAT_V1_PROPERTY, ENABLE_ICEBERG_WRITER_COMPAT_V3_PROPERTY,
    ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY, ENABLE_ROW_TRACKING_PROPERTY,
    ENABLE_TYPE_WIDENING_PROPERTY, ENABLE_VARIANT_SHREDDING_PROPERTY,
    FILE_TYPE_WRITE_LOCATION_PROPERTY, IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY,
    IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY, ISOLATION_LEVEL_PROPERTY,
    LOG_RETENTION_DURATION_PROPERTY, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY,
    MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY, MIN_READER_VERSION_PROPERTY,
    MIN_WRITER_VERSION_PROPERTY, OPTIMIZE_WRITE_PROPERTY, PARQUET_COMPRESSION_CODEC_PROPERTY,
    PARQUET_FORMAT_VERSION_PROPERTY, RANDOM_PREFIX_LENGTH_PROPERTY,
    RANDOMIZE_FILE_PREFIXES_PROPERTY, ROW_TRACKING_SUSPENDED_PROPERTY,
    SET_TRANSACTION_RETENTION_DURATION_PROPERTY, TARGET_FILE_SIZE_PROPERTY,
    TUNE_FILE_SIZES_FOR_REWRITES_PROPERTY,
};
pub(crate) use config::{
    canonicalize_property_batch_for_create, canonicalize_property_batch_for_update,
    is_delta_property_key, is_table_feature_signal_key, strip_table_feature_signal_prefix,
    validate_log_and_deleted_file_retention, validate_property_values_for_create,
    validate_property_values_for_update, validate_retention_for_property_adds,
};
pub use definition::{InvalidBoolean, InvalidPropertyValue, TableProperty, TablePropertyError};
#[cfg(feature = "adaptive-metadata-in-dev")]
pub(crate) use deserialize::parse_bool;
pub use interval::ParseIntervalError;

/// Prefix for delta table properties (e.g., `delta.enableChangeDataFeed`, `delta.appendOnly`).
pub const DELTA_PROPERTY_PREFIX: &str = "delta.";

// Table property key constants
pub(crate) const APPEND_ONLY: &str = "delta.appendOnly";
pub(crate) const AUTO_COMPACT: &str = "delta.autoOptimize.autoCompact";
pub(crate) const OPTIMIZE_WRITE: &str = "delta.autoOptimize.optimizeWrite";
pub(crate) const CHECKPOINT_INTERVAL: &str = "delta.checkpointInterval";
pub(crate) const CHECKPOINT_WRITE_STATS_AS_JSON: &str = "delta.checkpoint.writeStatsAsJson";
pub(crate) const CHECKPOINT_WRITE_STATS_AS_STRUCT: &str = "delta.checkpoint.writeStatsAsStruct";
pub(crate) const COLUMN_MAPPING_MODE: &str = "delta.columnMapping.mode";
pub(crate) const COLUMN_MAPPING_MAX_COLUMN_ID: &str = "delta.columnMapping.maxColumnId";
pub(crate) const DATA_SKIPPING_NUM_INDEXED_COLS: &str = "delta.dataSkippingNumIndexedCols";
pub(crate) const DATA_SKIPPING_STATS_COLUMNS: &str = "delta.dataSkippingStatsColumns";
pub(crate) const DELETED_FILE_RETENTION_DURATION: &str = "delta.deletedFileRetentionDuration";
pub(crate) const ENABLE_CHANGE_DATA_FEED: &str = "delta.enableChangeDataFeed";
pub(crate) const ENABLE_DELETION_VECTORS: &str = "delta.enableDeletionVectors";
pub(crate) const ENABLE_TYPE_WIDENING: &str = "delta.enableTypeWidening";
pub(crate) const ENABLE_ICEBERG_COMPAT_V1: &str = "delta.enableIcebergCompatV1";
pub(crate) const ENABLE_ICEBERG_COMPAT_V2: &str = "delta.enableIcebergCompatV2";
pub(crate) const ENABLE_ICEBERG_COMPAT_V3: &str = "delta.enableIcebergCompatV3";
pub(crate) const ENABLE_ICEBERG_NATIVE_V4: &str = "delta.enableIcebergNativeV4";
pub(crate) const ENABLE_ICEBERG_WRITER_COMPAT_V1: &str = "delta.enableIcebergWriterCompatV1";
pub(crate) const ENABLE_ICEBERG_WRITER_COMPAT_V3: &str = "delta.enableIcebergWriterCompatV3";
pub(crate) const ENABLE_VARIANT_SHREDDING: &str = "delta.enableVariantShredding";
pub(crate) const ISOLATION_LEVEL: &str = "delta.isolationLevel";
pub(crate) const LOG_RETENTION_DURATION: &str = "delta.logRetentionDuration";
pub(crate) const ENABLE_EXPIRED_LOG_CLEANUP: &str = "delta.enableExpiredLogCleanup";
pub(crate) const RANDOMIZE_FILE_PREFIXES: &str = "delta.randomizeFilePrefixes";
pub(crate) const RANDOM_PREFIX_LENGTH: &str = "delta.randomPrefixLength";
pub(crate) const SET_TRANSACTION_RETENTION_DURATION: &str = "delta.setTransactionRetentionDuration";
pub(crate) const TARGET_FILE_SIZE: &str = "delta.targetFileSize";
pub(crate) const TUNE_FILE_SIZES_FOR_REWRITES: &str = "delta.tuneFileSizesForRewrites";
pub(crate) const CHECKPOINT_POLICY: &str = "delta.checkpointPolicy";
pub(crate) const ENABLE_ROW_TRACKING: &str = "delta.enableRowTracking";
pub(crate) const MATERIALIZED_ROW_ID_COLUMN_NAME: &str =
    "delta.rowTracking.materializedRowIdColumnName";
pub(crate) const MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME: &str =
    "delta.rowTracking.materializedRowCommitVersionColumnName";
pub(crate) const ROW_TRACKING_SUSPENDED: &str = "delta.rowTrackingSuspended";
pub(crate) const PARQUET_FORMAT_VERSION: &str = "delta.parquet.format.version";
pub(crate) const PARQUET_COMPRESSION_CODEC: &str = "delta.parquet.compression.codec";
pub(crate) const ENABLE_IN_COMMIT_TIMESTAMPS: &str = "delta.enableInCommitTimestamps";
pub(crate) const IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION: &str =
    "delta.inCommitTimestampEnablementVersion";
pub(crate) const IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP: &str =
    "delta.inCommitTimestampEnablementTimestamp";
pub(crate) const CHECK_CONSTRAINT_PREFIX: &str = "delta.constraints.";
pub(crate) const FILE_TYPE_WRITE_LOCATION: &str = "delta.fileType.writeLocation";

/// Delta table properties. These are parsed from the 'configuration' map in the most recent
/// 'Metadata' action of a table.
///
/// # Retention durations
///
/// CREATE and ALTER parse newly supplied retention values without allowing nanosecond units.
/// Stored values use the same complete parser with nanosecond units enabled, including compound
/// values such as `interval 1 day 1 nanosecond`. ALTER may retain these values unchanged when
/// updating another property.
///
/// Retention durations accept one or more number/unit pairs such as `interval 7 days 1 hour`.
/// Units are case-insensitive and the `interval ` prefix is optional. The fixed-length units
/// are weeks, days, hours, minutes, seconds, milliseconds, and microseconds, plus nanoseconds
/// when reading stored values. Fractional seconds accept up to nine decimal places and truncate
/// to microseconds per component in both modes.
///
/// Calendar months and years have no fixed duration, so their net month count must be zero:
/// `interval 1 month` is rejected, while `interval 1 year -12 months 1 day` is one day. Both modes
/// use Spark's whitespace rules and separate month, day, and time accumulator bounds. Their
/// combined fixed duration must be nonnegative. Stored nanosecond components retain their
/// precision.
///
/// A malformed or unsupported stored interval, such as `interval 7 days foo`, returns
/// [`KernelError::ParseIntervalError`] when constructing a snapshot or interpreting historical
/// metadata. An absent property has a `None` field.
///
/// Retention fields expose the parsed [`Duration`], including sub-millisecond precision.
/// CREATE and ALTER compare log retention and deleted-file retention in whole milliseconds,
/// matching expiration calculations.
///
/// Reference: <https://github.com/delta-io/delta/blob/master/spark/src/main/scala/org/apache/spark/sql/delta/DeltaConfig.scala>
#[derive(Debug, Clone, Eq, PartialEq, Default)]
#[non_exhaustive]
pub struct TableProperties {
    /// true for this Delta table to be append-only. If append-only, existing records cannot be
    /// deleted, and existing values cannot be updated. See [append-only tables] in the protocol.
    ///
    /// [append-only tables]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#append-only-tables
    pub append_only: Option<bool>,

    /// true for Delta Lake to automatically optimize the layout of the files for this Delta table.
    pub auto_compact: Option<bool>,

    /// true for Delta Lake to automatically optimize the layout of the files for this Delta table
    /// during writes.
    pub optimize_write: Option<bool>,

    /// Interval (expressed as number of commits) after which a new checkpoint should be created.
    /// E.g. if checkpoint interval = 10, then a checkpoint should be written every 10 commits.
    pub checkpoint_interval: Option<NonZero<u64>>,

    /// true for Delta Lake to write file statistics in checkpoints in JSON format for the stats
    /// column.
    pub checkpoint_write_stats_as_json: Option<bool>,

    /// true for Delta Lake to write file statistics to checkpoints in struct format for the
    /// stats_parsed column and to write partition values as a struct for partitionValues_parsed.
    pub checkpoint_write_stats_as_struct: Option<bool>,

    /// Whether column mapping is enabled for Delta table columns and the corresponding
    /// Parquet columns that use different names.
    pub column_mapping_mode: Option<ColumnMappingMode>,

    /// The largest column-mapping ID assigned in the table schema. ALTER TABLE operations
    /// that add new column-mapped columns must allocate IDs strictly greater than this value
    /// and bump the property accordingly.
    pub column_mapping_max_column_id: Option<i64>,

    /// The number of columns for Delta Lake to collect statistics about for data skipping.
    /// A value of -1 means to collect statistics for all columns. Updating this property does
    /// not automatically collect statistics again; instead, it redefines the statistics schema
    /// of the Delta table. Specifically, it changes the behavior of future statistics collection
    /// (such as during appends and optimizations) as well as data skipping (such as ignoring
    /// column statistics beyond this number, even when such statistics exist).
    pub data_skipping_num_indexed_cols: Option<DataSkippingNumIndexedCols>,

    /// A comma-separated list of column names on which Delta Lake collects statistics to enhance
    /// data skipping functionality. This property takes precedence over
    /// `delta.dataSkippingNumIndexedCols`.
    pub data_skipping_stats_columns: Option<Vec<ColumnName>>,

    /// The shortest duration for Delta Lake to keep logically deleted data files before deleting
    /// them physically. This is to prevent failures in stale readers after compactions or
    /// partition overwrites.
    ///
    /// This value should be large enough to ensure that:
    ///
    /// * It is larger than the longest possible duration of a job if you run VACUUM when there are
    ///   concurrent readers or writers accessing the Delta table.
    /// * If you run a streaming query that reads from the table, that query does not stop for
    ///   longer than this value. Otherwise, the query may not be able to restart, as it must still
    ///   read old files.
    ///
    /// See [retention durations](Self#retention-durations) for syntax and validation.
    pub deleted_file_retention_duration: Option<Duration>,

    /// true to enable change data feed.
    pub enable_change_data_feed: Option<bool>,

    /// true to enable deletion vectors and predictive I/O for updates.
    pub enable_deletion_vectors: Option<bool>,

    /// Whether widening the type of an existing column or field is allowed, either manually using
    /// ALTER TABLE CHANGE COLUMN or automatically if automatic schema evolution is enabled.
    pub enable_type_widening: Option<bool>,

    /// Whether Iceberg compatibility V1 is enabled for this table. When enabled, Delta Lake
    /// ensures compatibility with Apache Iceberg V1 table format.
    pub enable_iceberg_compat_v1: Option<bool>,

    /// Whether Iceberg compatibility V2 is enabled for this table. When enabled, Delta Lake
    /// ensures compatibility with Apache Iceberg V2 table format.
    pub enable_iceberg_compat_v2: Option<bool>,

    /// Whether Iceberg compatibility V3 is enabled for this table. When enabled, Delta Lake
    /// ensures compatibility with Apache Iceberg V3 table format.
    pub enable_iceberg_compat_v3: Option<bool>,

    /// When enabled, table content metadata is kept in the Adaptive Metadata Tree (AMT).
    pub enable_iceberg_native_v4: Option<bool>,

    /// Whether Iceberg writer compatibility V1 is enabled for this table. When `true` and the
    /// protocol lists `icebergWriterCompatV1`, writers must keep the table safe to read and write
    /// as an Apache Iceberg table: column mapping in `id` mode with physical names `col-<id>`, on
    /// top of IcebergCompatV2. Kernel parses this flag but does not enforce these rules. See the
    /// [IcebergWriterCompatV1 RFC].
    ///
    /// [IcebergWriterCompatV1 RFC]: https://github.com/delta-io/delta/blob/master/protocol_rfcs/iceberg-writer-compat-v1.md
    pub enable_iceberg_writer_compat_v1: Option<bool>,

    /// Whether Iceberg writer compatibility V3 is enabled for this table. Kernel parses this flag
    /// but does not implement the feature.
    pub enable_iceberg_writer_compat_v3: Option<bool>,

    /// Whether variant shredding is enabled for this table. When `true` and the protocol lists
    /// `variantShredding` or `variantShredding-preview`, writers may write variant columns in
    /// shredded form; otherwise they must write them unshredded. See [variant shredding] in the
    /// protocol.
    ///
    /// [variant shredding]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#variant-shredding
    pub enable_variant_shredding: Option<bool>,

    /// The degree to which a transaction must be isolated from modifications made by concurrent
    /// transactions.
    ///
    /// Valid values are `Serializable` and `WriteSerializable`.
    pub isolation_level: Option<IsolationLevel>,

    /// How long the history for a Delta table is kept.
    ///
    /// Each time a checkpoint is written, Delta Lake automatically cleans up log entries older
    /// than the retention interval. If you set this property to a large enough value, many log
    /// entries are retained. This should not impact performance as operations against the log are
    /// constant time. Operations on history are parallel but will become more expensive as the log
    /// size increases.
    ///
    /// See [retention durations](Self#retention-durations) for syntax and validation.
    pub log_retention_duration: Option<Duration>,

    /// Whether to clean up expired checkpoints/commits in the delta log.
    pub enable_expired_log_cleanup: Option<bool>,

    /// true for Delta to generate a random prefix for a file path instead of partition
    /// information.
    ///
    /// For example, this may improve Amazon S3 performance when Delta Lake needs to send very high
    /// volumes of Amazon S3 calls to better partition across S3 servers.
    pub randomize_file_prefixes: Option<bool>,

    /// The number of characters to use for random file path prefixes. Used when
    /// `delta.randomizeFilePrefixes` is true or when column mapping is enabled.
    pub random_prefix_length: Option<NonZero<u64>>,

    /// The shortest duration within which new snapshots will retain transaction identifiers (for
    /// example, SetTransactions). When a new snapshot sees a transaction identifier older than or
    /// equal to the duration specified by this property, the snapshot considers it expired and
    /// ignores it. The SetTransaction identifier is used when making the writes idempotent.
    ///
    /// See [retention durations](Self#retention-durations) for syntax and validation.
    pub set_transaction_retention_duration: Option<Duration>,

    /// The target file size in bytes or higher units for file tuning. For example, 104857600
    /// (bytes) or 100mb.
    pub target_file_size: Option<NonZero<u64>>,

    /// The target file size in bytes or higher units for file tuning. For example, 104857600
    /// (bytes) or 100mb.
    pub tune_file_sizes_for_rewrites: Option<bool>,

    /// 'classic' for classic Delta Lake checkpoints. 'v2' for v2 checkpoints.
    pub checkpoint_policy: Option<CheckpointPolicy>,

    /// Whether to enable row tracking for the table.
    ///
    /// When row tracking is enabled, all rows are guaranteed to have a row ID and commit version.
    pub enable_row_tracking: Option<bool>,

    /// Whether to explicitly suspend generating row tracking metadata during writes even if
    /// row tracking is supported.
    pub row_tracking_suspended: Option<bool>,

    /// The name of the internal column that contains the materialized row ID.
    pub materialized_row_id_column_name: Option<String>,

    /// The name of the internal column that contains the materialized row commit version.
    pub materialized_row_commit_version_column_name: Option<String>,

    /// The Parquet format version used when writing data files. Valid values are `"1.0.0"`
    /// (DataPageV1) and any `"2.x.x"` such as `"2.12.0"` (DataPageV2). Writers SHOULD default
    /// to `"1.0.0"` when absent. Connectors read this to configure their Parquet writers.
    pub parquet_format_version: Option<String>,

    /// Compression codec to use when writing new Parquet data and checkpoint files. Connectors
    /// SHOULD honor this property when configuring their Parquet writer. Use
    /// [`TableProperties::compression_codec_or_default`] to apply the protocol-recommended
    /// fallback ([`ParquetCompressionCodec::Zstd`]) when this field is `None`.
    pub parquet_compression_codec: Option<ParquetCompressionCodec>,

    /// Whether to enable [In-Commit Timestamps]. The in-commit timestamps writer feature strongly
    /// associates a monotonically increasing timestamp with each commit by storing it in the
    /// commit's metadata.
    ///
    /// [In-Commit Timestamps]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#in-commit-timestamps
    pub enable_in_commit_timestamps: Option<bool>,

    /// The version of the table at which in-commit timestamps were enabled.
    pub in_commit_timestamp_enablement_version: Option<Version>,

    /// The timestamp of the table at which in-commit timestamps were enabled. This must be the
    /// same as the inCommitTimestamp of the commit when this feature was enabled.
    pub in_commit_timestamp_enablement_timestamp: Option<i64>,

    /// Where writers write the files of new `file` references: a table-root-relative path under
    /// `_files`, or an absolute URI outside the table root. When absent, the write location is
    /// `_files`. An internal property that users cannot set, change or remove; only the system
    /// that allocates the write location, such as a catalog, sets it. Kernel never consults it to
    /// resolve a `uri`. Use [`BoundWriteContext::new_referenced_file_path`] to get a location
    /// under it, which also validates the value.
    ///
    /// [`BoundWriteContext::new_referenced_file_path`]:
    ///     crate::transaction::BoundWriteContext::new_referenced_file_path
    pub file_type_write_location: Option<String>,

    /// The table's [CHECK constraints], one per `delta.constraints.<name>` property, sorted by
    /// name and then SQL.
    ///
    /// Kernel follows the protocol's key format strictly and recognizes only the lowercase
    /// `delta.constraints.` prefix. Delta Spark is more lenient: it also treats keys whose prefix
    /// differs only in case, such as `DELTA.CONSTRAINTS.<name>`, as constraints and enforces them.
    /// Kernel doesn't support such keys and leaves them in
    /// [`unknown_properties`](Self::unknown_properties).
    ///
    /// [CHECK constraints]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#check-constraints
    pub check_constraints: Vec<CheckConstraint>,

    /// Unrecognized keys and unparsed non-retention values retained as raw key/value pairs.
    ///
    /// Invalid `delta.dataSkippingNumIndexedCols`, `delta.isolationLevel`, and
    /// `delta.checkpointPolicy` values leave their typed fields unset and are excluded here.
    /// Invalid retention values make [`Self::try_from_iter`] return an error.
    pub unknown_properties: HashMap<String, String>,
}

impl TableProperties {
    /// Returns whether to write file statistics as JSON in checkpoints.
    /// Default: `true` per the Delta protocol.
    pub fn should_write_stats_as_json(&self) -> bool {
        self.checkpoint_write_stats_as_json.unwrap_or(true)
    }

    /// Returns whether to write file statistics as parsed structs in checkpoints.
    /// Default: `false` per the Delta protocol.
    pub fn should_write_stats_as_struct(&self) -> bool {
        self.checkpoint_write_stats_as_struct.unwrap_or(false)
    }

    /// Returns whether to emit a random alphanumeric prefix in file paths regardless of column
    /// mapping mode. Default: `false`.
    pub fn should_randomize_file_prefixes(&self) -> bool {
        self.randomize_file_prefixes.unwrap_or(false)
    }

    /// Returns the number of characters to use for random file path prefixes.
    /// Default: `2`.
    pub fn random_prefix_length(&self) -> NonZero<usize> {
        const DEFAULT: NonZero<usize> = NonZero::<usize>::new(2).unwrap();
        self.random_prefix_length
            .and_then(|n| usize::try_from(n.get()).ok())
            .and_then(NonZero::new)
            .unwrap_or(DEFAULT)
    }

    /// Returns the Parquet compression codec for new data and checkpoint files, applying the
    /// Delta protocol's recommended fallback ([`ParquetCompressionCodec::Zstd`]) when the
    /// table property is absent.
    ///
    /// Use the returned value's `Display` impl (`codec.to_string()`) or `Into<&'static str>`
    /// (`codec.into()`) to get the canonical Delta-protocol string for a Parquet writer.
    pub fn compression_codec_or_default(&self) -> ParquetCompressionCodec {
        self.parquet_compression_codec
            .unwrap_or(ParquetCompressionCodec::Zstd)
    }
}

/// Default number of leaf columns to collect statistics on when `dataSkippingNumIndexedCols`
/// is not specified.
pub const DEFAULT_NUM_INDEXED_COLS: u64 = 32;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum DataSkippingNumIndexedCols {
    AllColumns,
    NumColumns(u64),
}

impl Default for DataSkippingNumIndexedCols {
    fn default() -> Self {
        DataSkippingNumIndexedCols::NumColumns(DEFAULT_NUM_INDEXED_COLS)
    }
}

impl TryFrom<&str> for DataSkippingNumIndexedCols {
    type Error = KernelError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let num: i64 = value.parse().map_err(|_| {
            KernelError::generic("couldn't parse DataSkippingNumIndexedCols to an integer")
        })?;
        match num {
            -1 => Ok(DataSkippingNumIndexedCols::AllColumns),
            x => Ok(DataSkippingNumIndexedCols::NumColumns(
                x.try_into().map_err(|_| {
                    KernelError::generic(
                        "couldn't parse DataSkippingNumIndexedCols to positive integer",
                    )
                })?,
            )),
        }
    }
}

/// The isolation level applied during transaction
///
/// Parsing ignores ASCII letter case.
#[derive(Debug, EnumString, Default, Copy, Clone, PartialEq, Eq)]
#[strum(serialize_all = "camelCase", ascii_case_insensitive)]
pub enum IsolationLevel {
    /// The strongest isolation level. It ensures that committed write operations
    /// and all reads are Serializable. Operations are allowed as long as there
    /// exists a serial sequence of executing them one-at-a-time that generates
    /// the same outcome as that seen in the table. For the write operations,
    /// the serial sequence is exactly the same as that seen in the table’s history.
    #[default]
    Serializable,

    /// A weaker isolation level than Serializable. It ensures only that the write
    /// operations (that is, not reads) are serializable. However, this is still stronger
    /// than Snapshot isolation.
    WriteSerializable,

    /// SnapshotIsolation is a guarantee that all reads made in a transaction will see a consistent
    /// snapshot of the database (in practice it reads the last committed values that existed at
    /// the time it started), and the transaction itself will successfully commit only if no
    /// updates it has made conflict with any concurrent updates made since that snapshot.
    SnapshotIsolation,
}

/// The checkpoint policy applied when writing checkpoints
#[derive(Debug, EnumString, Default, Clone, PartialEq, Eq)]
#[strum(serialize_all = "camelCase")]
pub enum CheckpointPolicy {
    /// classic Delta Lake checkpoints
    #[default]
    Classic,
    /// v2 checkpoints
    V2,
}

/// Compression codec for newly written Parquet data files, controlled by the
/// `delta.parquet.compression.codec` table property.
///
/// Per the Delta protocol, parsing is case-insensitive, and `none` is accepted as an alias for
/// `uncompressed`. When the property is absent, writers SHOULD default to [`Self::Zstd`].
///
/// See [Table Properties] in the Delta protocol.
///
/// [Table Properties]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#table-properties
#[derive(Debug, Display, EnumString, IntoStaticStr, Copy, Clone, PartialEq, Eq)]
#[strum(serialize_all = "snake_case", ascii_case_insensitive)]
pub enum ParquetCompressionCodec {
    /// `zstd`. Recommended fallback per the Delta protocol when the property is absent.
    Zstd,
    /// `uncompressed` (alias: `none`). No compression.
    #[strum(serialize = "uncompressed", serialize = "none")]
    Uncompressed,
    /// `snappy`.
    Snappy,
    /// `gzip`.
    Gzip,
    /// `lz4`. Deprecated by the Delta protocol (Hadoop framing); prefer [`Self::Lz4Raw`].
    Lz4,
    /// `lz4_raw`. LZ4 block format.
    Lz4Raw,
}

/// Format of Parquet data pages selected by `delta.parquet.format.version`.
///
/// Depending on the engine, selecting a format may also change the Parquet footer version and
/// default encodings.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum ParquetDataPageFormat {
    /// DataPageV1 pages, compatible with Parquet format `1.0.0`.
    DataPageV1,
    /// DataPageV2 pages, compatible with Parquet format `2.MINOR.PATCH`.
    DataPageV2,
}

/// One CHECK constraint: its name and the raw SQL stored under `delta.constraints.<name>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckConstraint {
    name: String,
    raw_sql: String,
}

impl CheckConstraint {
    /// The constraint's name: the `<name>` suffix of its `delta.constraints.<name>` config key.
    /// Empty for a constraint stored under the bare `delta.constraints.` key.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The constraint's boolean SQL expression, verbatim from the table configuration.
    pub fn raw_sql(&self) -> &str {
        &self.raw_sql
    }
}

/// Returns the CHECK constraint name for a `delta.constraints.<name>` configuration key, or `None`
/// for any other key.
///
/// The prefix must be lowercase, as in the Delta protocol's key format, and the name keeps its
/// original case. The bare prefix yields an empty name, because other Delta writers enforce such a
/// key as a constraint.
pub(crate) fn strip_check_constraint_prefix(key: &str) -> Option<&str> {
    key.strip_prefix(CHECK_CONSTRAINT_PREFIX)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use rstest::rstest;

    use super::*;
    use crate::expressions::column_name;

    #[test]
    fn test_property_key_constants() {
        // Verify all property key constants have the correct string values.
        // This also ensures coverage tools recognize these lines as exercised.
        assert_eq!(APPEND_ONLY, "delta.appendOnly");
        assert_eq!(
            ENABLE_ICEBERG_WRITER_COMPAT_V1,
            "delta.enableIcebergWriterCompatV1"
        );
        assert_eq!(
            ENABLE_ICEBERG_WRITER_COMPAT_V3,
            "delta.enableIcebergWriterCompatV3"
        );
        assert_eq!(ENABLE_VARIANT_SHREDDING, "delta.enableVariantShredding");
        assert_eq!(AUTO_COMPACT, "delta.autoOptimize.autoCompact");
        assert_eq!(OPTIMIZE_WRITE, "delta.autoOptimize.optimizeWrite");
        assert_eq!(CHECKPOINT_INTERVAL, "delta.checkpointInterval");
        assert_eq!(
            CHECKPOINT_WRITE_STATS_AS_JSON,
            "delta.checkpoint.writeStatsAsJson"
        );
        assert_eq!(
            CHECKPOINT_WRITE_STATS_AS_STRUCT,
            "delta.checkpoint.writeStatsAsStruct"
        );
        assert_eq!(COLUMN_MAPPING_MODE, "delta.columnMapping.mode");
        assert_eq!(
            DATA_SKIPPING_NUM_INDEXED_COLS,
            "delta.dataSkippingNumIndexedCols"
        );
        assert_eq!(
            DATA_SKIPPING_STATS_COLUMNS,
            "delta.dataSkippingStatsColumns"
        );
        assert_eq!(
            DELETED_FILE_RETENTION_DURATION,
            "delta.deletedFileRetentionDuration"
        );
        assert_eq!(ENABLE_CHANGE_DATA_FEED, "delta.enableChangeDataFeed");
        assert_eq!(ENABLE_DELETION_VECTORS, "delta.enableDeletionVectors");
        assert_eq!(ENABLE_TYPE_WIDENING, "delta.enableTypeWidening");
        assert_eq!(ENABLE_ICEBERG_COMPAT_V1, "delta.enableIcebergCompatV1");
        assert_eq!(ENABLE_ICEBERG_COMPAT_V2, "delta.enableIcebergCompatV2");
        assert_eq!(ENABLE_ICEBERG_COMPAT_V3, "delta.enableIcebergCompatV3");
        assert_eq!(ENABLE_ICEBERG_NATIVE_V4, "delta.enableIcebergNativeV4");
        assert_eq!(ISOLATION_LEVEL, "delta.isolationLevel");
        assert_eq!(LOG_RETENTION_DURATION, "delta.logRetentionDuration");
        assert_eq!(ENABLE_EXPIRED_LOG_CLEANUP, "delta.enableExpiredLogCleanup");
        assert_eq!(RANDOMIZE_FILE_PREFIXES, "delta.randomizeFilePrefixes");
        assert_eq!(RANDOM_PREFIX_LENGTH, "delta.randomPrefixLength");
        assert_eq!(
            SET_TRANSACTION_RETENTION_DURATION,
            "delta.setTransactionRetentionDuration"
        );
        assert_eq!(TARGET_FILE_SIZE, "delta.targetFileSize");
        assert_eq!(
            TUNE_FILE_SIZES_FOR_REWRITES,
            "delta.tuneFileSizesForRewrites"
        );
        assert_eq!(CHECKPOINT_POLICY, "delta.checkpointPolicy");
        assert_eq!(ENABLE_ROW_TRACKING, "delta.enableRowTracking");
        assert_eq!(
            MATERIALIZED_ROW_ID_COLUMN_NAME,
            "delta.rowTracking.materializedRowIdColumnName"
        );
        assert_eq!(
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
            "delta.rowTracking.materializedRowCommitVersionColumnName"
        );
        assert_eq!(ROW_TRACKING_SUSPENDED, "delta.rowTrackingSuspended");
        assert_eq!(PARQUET_FORMAT_VERSION, "delta.parquet.format.version");
        assert_eq!(PARQUET_COMPRESSION_CODEC, "delta.parquet.compression.codec");
        assert_eq!(
            ENABLE_IN_COMMIT_TIMESTAMPS,
            "delta.enableInCommitTimestamps"
        );
        assert_eq!(
            IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION,
            "delta.inCommitTimestampEnablementVersion"
        );
        assert_eq!(
            IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP,
            "delta.inCommitTimestampEnablementTimestamp"
        );
        assert_eq!(FILE_TYPE_WRITE_LOCATION, "delta.fileType.writeLocation");
    }

    #[test]
    fn test_parse_type_widening() {
        let properties = HashMap::from([(ENABLE_TYPE_WIDENING.to_string(), "true".to_string())]);
        let table_properties = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(table_properties.enable_type_widening, Some(true));

        let properties = HashMap::from([(ENABLE_TYPE_WIDENING.to_string(), "false".to_string())]);
        let table_properties = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(table_properties.enable_type_widening, Some(false));
    }

    #[test]
    fn test_parse_iceberg_compat_v1() {
        let properties =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V1.to_string(), "true".to_string())]);
        let table_properties = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(table_properties.enable_iceberg_compat_v1, Some(true));

        let properties =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V1.to_string(), "false".to_string())]);
        let table_properties = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(table_properties.enable_iceberg_compat_v1, Some(false));
    }

    #[test]
    fn test_parse_iceberg_compat_v2() {
        let properties =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V2.to_string(), "true".to_string())]);
        let table_properties = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(table_properties.enable_iceberg_compat_v2, Some(true));

        let properties =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V2.to_string(), "false".to_string())]);
        let table_properties = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(table_properties.enable_iceberg_compat_v2, Some(false));
    }

    #[test]
    fn test_parse_iceberg_compat_v3() {
        let properties =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V3.to_string(), "true".to_string())]);
        let table_properties = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(table_properties.enable_iceberg_compat_v3, Some(true));

        let properties =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V3.to_string(), "false".to_string())]);
        let table_properties = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(table_properties.enable_iceberg_compat_v3, Some(false));
    }

    #[rstest]
    #[case::append_only(APPEND_ONLY)]
    #[case::iceberg_writer_compat_v1(ENABLE_ICEBERG_WRITER_COMPAT_V1)]
    #[case::iceberg_writer_compat_v3(ENABLE_ICEBERG_WRITER_COMPAT_V3)]
    #[case::variant_shredding(ENABLE_VARIANT_SHREDDING)]
    fn known_key_unknown_val(#[case] key: &str) {
        let properties = HashMap::from([(key.to_string(), "wack".to_string())]);
        let table_properties = TableProperties::try_from_iter(properties.iter()).unwrap();
        let unknown_properties = HashMap::from([(key.to_string(), "wack".to_string())]);
        let expected = TableProperties {
            unknown_properties,
            ..Default::default()
        };
        assert_eq!(table_properties, expected);
    }

    #[test]
    fn column_mapping_max_column_id_invalid_falls_through_to_unknown() {
        // Non-integer and negative values are invalid; following the established pattern,
        // they fall through to `unknown_properties` rather than failing the whole parse.
        for invalid in ["not_a_number", "-5", "1.5"] {
            let properties = HashMap::from([(
                COLUMN_MAPPING_MAX_COLUMN_ID.to_string(),
                invalid.to_string(),
            )]);
            let parsed = TableProperties::try_from_iter(properties.iter()).unwrap();
            assert_eq!(
                parsed.column_mapping_max_column_id, None,
                "input: {invalid}"
            );
            assert!(
                parsed
                    .unknown_properties
                    .contains_key(COLUMN_MAPPING_MAX_COLUMN_ID)
            );
        }
    }

    #[rstest]
    #[case::name_lower("name", ColumnMappingMode::Name)]
    #[case::name_capitalized("Name", ColumnMappingMode::Name)]
    #[case::name_upper("NAME", ColumnMappingMode::Name)]
    #[case::id_capitalized("Id", ColumnMappingMode::Id)]
    #[case::none_upper("NONE", ColumnMappingMode::None)]
    fn column_mapping_mode_parses_case_insensitively(
        #[case] value: &str,
        #[case] expected: ColumnMappingMode,
    ) {
        let properties = HashMap::from([(COLUMN_MAPPING_MODE.to_string(), value.to_string())]);
        let parsed = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(parsed.column_mapping_mode, Some(expected));
        assert!(parsed.unknown_properties.is_empty());
    }

    #[test]
    fn column_mapping_mode_invalid_falls_through_to_unknown() {
        let properties = HashMap::from([(COLUMN_MAPPING_MODE.to_string(), "custom".to_string())]);
        let parsed = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(parsed.column_mapping_mode, None);
        assert_eq!(parsed.unknown_properties, properties);
    }

    #[test]
    fn column_mapping_max_column_id_zero_is_valid() {
        let properties =
            HashMap::from([(COLUMN_MAPPING_MAX_COLUMN_ID.to_string(), "0".to_string())]);
        let parsed = TableProperties::try_from_iter(properties.iter()).unwrap();
        assert_eq!(parsed.column_mapping_max_column_id, Some(0));
    }

    #[test]
    fn allow_unknown_keys() {
        let properties = [("unknown_properties".to_string(), "two words".to_string())];
        let actual = TableProperties::try_from_iter(properties.clone()).unwrap();
        let expected = TableProperties {
            unknown_properties: HashMap::from(properties),
            ..Default::default()
        };
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_empty_table_properties() {
        let map: HashMap<String, String> = HashMap::new();
        let actual = TableProperties::try_from_iter(map.iter()).unwrap();
        let default_table_properties = TableProperties::default();
        assert_eq!(actual, default_table_properties);
    }

    #[test]
    fn test_parse_table_properties() {
        let properties = [
            (APPEND_ONLY, "true"),
            (OPTIMIZE_WRITE, "true"),
            (AUTO_COMPACT, "true"),
            (CHECKPOINT_INTERVAL, "101"),
            (CHECKPOINT_WRITE_STATS_AS_JSON, "true"),
            (CHECKPOINT_WRITE_STATS_AS_STRUCT, "true"),
            (COLUMN_MAPPING_MODE, "id"),
            (COLUMN_MAPPING_MAX_COLUMN_ID, "42"),
            (DATA_SKIPPING_NUM_INDEXED_COLS, "-1"),
            (DATA_SKIPPING_STATS_COLUMNS, "col1,col2"),
            (DELETED_FILE_RETENTION_DURATION, "interval 1 second"),
            (ENABLE_CHANGE_DATA_FEED, "true"),
            (ENABLE_DELETION_VECTORS, "true"),
            (ENABLE_TYPE_WIDENING, "true"),
            (ENABLE_ICEBERG_COMPAT_V1, "true"),
            (ENABLE_ICEBERG_COMPAT_V2, "true"),
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (ENABLE_ICEBERG_NATIVE_V4, "true"),
            (ENABLE_ICEBERG_WRITER_COMPAT_V1, "true"),
            (ENABLE_ICEBERG_WRITER_COMPAT_V3, "false"),
            (ENABLE_VARIANT_SHREDDING, "true"),
            (ISOLATION_LEVEL, "snapshotIsolation"),
            (LOG_RETENTION_DURATION, "interval 2 seconds"),
            (ENABLE_EXPIRED_LOG_CLEANUP, "true"),
            (RANDOMIZE_FILE_PREFIXES, "true"),
            (RANDOM_PREFIX_LENGTH, "1001"),
            (SET_TRANSACTION_RETENTION_DURATION, "interval 60 seconds"),
            (TARGET_FILE_SIZE, "1000000000"),
            (TUNE_FILE_SIZES_FOR_REWRITES, "true"),
            (CHECKPOINT_POLICY, "v2"),
            (ENABLE_ROW_TRACKING, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME, "_row-id-col-some_uuid"),
            (
                MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
                "_row-commit-version-col-some_uuid",
            ),
            (ROW_TRACKING_SUSPENDED, "false"),
            (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
            (IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION, "15"),
            (IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP, "1612345678"),
            (PARQUET_FORMAT_VERSION, "2.12.0"),
            (PARQUET_COMPRESSION_CODEC, "zstd"),
            (FILE_TYPE_WRITE_LOCATION, "_files/p1"),
        ];
        let actual = TableProperties::try_from_iter(properties).unwrap();
        let expected = TableProperties {
            append_only: Some(true),
            optimize_write: Some(true),
            auto_compact: Some(true),
            checkpoint_interval: Some(NonZero::new(101).unwrap()),
            checkpoint_write_stats_as_json: Some(true),
            checkpoint_write_stats_as_struct: Some(true),
            column_mapping_mode: Some(ColumnMappingMode::Id),
            column_mapping_max_column_id: Some(42),
            data_skipping_num_indexed_cols: Some(DataSkippingNumIndexedCols::AllColumns),
            data_skipping_stats_columns: Some(vec![column_name!("col1"), column_name!("col2")]),
            deleted_file_retention_duration: Some(Duration::new(1, 0)),
            enable_change_data_feed: Some(true),
            enable_deletion_vectors: Some(true),
            enable_type_widening: Some(true),
            enable_iceberg_compat_v1: Some(true),
            enable_iceberg_compat_v2: Some(true),
            enable_iceberg_compat_v3: Some(true),
            enable_iceberg_native_v4: Some(true),
            enable_iceberg_writer_compat_v1: Some(true),
            enable_iceberg_writer_compat_v3: Some(false),
            enable_variant_shredding: Some(true),
            isolation_level: Some(IsolationLevel::SnapshotIsolation),
            log_retention_duration: Some(Duration::new(2, 0)),
            enable_expired_log_cleanup: Some(true),
            randomize_file_prefixes: Some(true),
            random_prefix_length: Some(NonZero::new(1001).unwrap()),
            set_transaction_retention_duration: Some(Duration::new(60, 0)),
            target_file_size: Some(NonZero::new(1_000_000_000).unwrap()),
            tune_file_sizes_for_rewrites: Some(true),
            checkpoint_policy: Some(CheckpointPolicy::V2),
            enable_row_tracking: Some(true),
            materialized_row_id_column_name: Some("_row-id-col-some_uuid".to_string()),
            materialized_row_commit_version_column_name: Some(
                "_row-commit-version-col-some_uuid".to_string(),
            ),
            row_tracking_suspended: Some(false),
            enable_in_commit_timestamps: Some(true),
            in_commit_timestamp_enablement_version: Some(15),
            parquet_format_version: Some("2.12.0".to_string()),
            parquet_compression_codec: Some(ParquetCompressionCodec::Zstd),
            in_commit_timestamp_enablement_timestamp: Some(1_612_345_678),
            file_type_write_location: Some("_files/p1".to_string()),
            check_constraints: vec![],
            unknown_properties: HashMap::new(),
        };
        assert_eq!(actual, expected);
    }

    #[test]
    fn check_constraint_keys_parse_into_check_constraints_sorted_by_name() {
        let config = [
            ("delta.constraints.positive", "amount > 1"),
            // A case variant of the name above and the bare prefix, which other Delta writers can
            // store and enforce.
            ("delta.constraints.POSITIVE", "amount > 0"),
            ("delta.constraints.", "1 > 0"),
            // Not CHECK constraints, so they stay in `unknown_properties`.
            ("custom.key", "value"),
            ("DELTA.CONSTRAINTS.positive", "amount > 2"),
        ];

        let props = TableProperties::try_from_iter(config).unwrap();

        let constraints: Vec<_> = props
            .check_constraints
            .iter()
            .map(|constraint| (constraint.name(), constraint.raw_sql()))
            .collect();
        let expected_constraints = [
            ("", "1 > 0"),
            ("POSITIVE", "amount > 0"),
            ("positive", "amount > 1"),
        ];
        assert_eq!(constraints, expected_constraints);
        let expected_unknown = HashMap::from([
            ("custom.key".to_string(), "value".to_string()),
            (
                "DELTA.CONSTRAINTS.positive".to_string(),
                "amount > 2".to_string(),
            ),
        ]);
        assert_eq!(props.unknown_properties, expected_unknown);
    }

    #[rstest]
    // Names a user would expect.
    #[case::lowercase_prefix("delta.constraints.c1", Some("c1"))]
    #[case::name_case_preserved("delta.constraints.MyCheck", Some("MyCheck"))]
    // Unusual names, accepted only because other Delta writers can store and enforce them.
    #[case::whitespace_name("delta.constraints. ", Some(" "))]
    #[case::whitespace_only_name("delta.constraints.   ", Some("   "))]
    #[case::bare_prefix_empty_name("delta.constraints.", Some(""))]
    // Keys that are not CHECK constraints. The prefix must be lowercase.
    #[case::uppercase_prefix("DELTA.CONSTRAINTS.c1", None)]
    #[case::mixed_case_prefix("Delta.Constraints.c1", None)]
    #[case::uppercase_bare_prefix("DELTA.CONSTRAINTS.", None)]
    #[case::unrecognized_long_key("delta.someOtherKey", None)]
    #[case::prefix_without_trailing_dot("delta.constraintsX", None)]
    #[case::too_short_for_prefix("delta.con", None)]
    fn check_constraint_prefix_matching(#[case] key: &str, #[case] expected_name: Option<&str>) {
        let name = strip_check_constraint_prefix(key);
        assert_eq!(name, expected_name);
    }
}
