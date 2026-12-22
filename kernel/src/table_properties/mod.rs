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

use strum::{Display, EnumString, IntoStaticStr};

use crate::KernelError;

mod catalog;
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
pub use collection::TableProperties;
pub(crate) use config::{
    canonicalize_property_batch_for_create, canonicalize_property_batch_for_update,
    canonicalize_property_key_for_update, is_delta_property_key, is_table_feature_signal_key,
    strip_table_feature_signal_prefix, validate_log_and_deleted_file_retention,
    validate_property_values_for_create, validate_property_values_for_update,
    validate_retention_for_property_changes,
};
pub use definition::{InvalidBoolean, InvalidPropertyValue, TableProperty, TablePropertyError};
pub use interval::ParseIntervalError;

/// Prefix for delta table properties (e.g., `delta.enableChangeDataFeed`, `delta.appendOnly`).
pub const DELTA_PROPERTY_PREFIX: &str = "delta.";

// Table property key constants
#[cfg(test)]
pub(crate) const APPEND_ONLY: &str = APPEND_ONLY_PROPERTY.key();
#[cfg(test)]
pub(crate) const AUTO_COMPACT: &str = AUTO_COMPACT_PROPERTY.key();
#[cfg(test)]
pub(crate) const OPTIMIZE_WRITE: &str = OPTIMIZE_WRITE_PROPERTY.key();
#[cfg(test)]
pub(crate) const CHECKPOINT_INTERVAL: &str = CHECKPOINT_INTERVAL_PROPERTY.key();
#[cfg(test)]
pub(crate) const CHECKPOINT_WRITE_STATS_AS_JSON: &str =
    CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY.key();
#[cfg(test)]
pub(crate) const CHECKPOINT_WRITE_STATS_AS_STRUCT: &str =
    CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY.key();
pub(crate) const COLUMN_MAPPING_MODE: &str = COLUMN_MAPPING_MODE_PROPERTY.key();
pub(crate) const COLUMN_MAPPING_MAX_COLUMN_ID: &str = COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY.key();
#[cfg(test)]
pub(crate) const DATA_SKIPPING_NUM_INDEXED_COLS: &str =
    DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY.key();
pub(crate) const DATA_SKIPPING_STATS_COLUMNS: &str = DATA_SKIPPING_STATS_COLUMNS_PROPERTY.key();
pub(crate) const DELETED_FILE_RETENTION_DURATION: &str =
    DELETED_FILE_RETENTION_DURATION_PROPERTY.key();
pub(crate) const ENABLE_CHANGE_DATA_FEED: &str = ENABLE_CHANGE_DATA_FEED_PROPERTY.key();
pub(crate) const ENABLE_DELETION_VECTORS: &str = ENABLE_DELETION_VECTORS_PROPERTY.key();
#[cfg(test)]
pub(crate) const ENABLE_TYPE_WIDENING: &str = ENABLE_TYPE_WIDENING_PROPERTY.key();
pub(crate) const ENABLE_ICEBERG_COMPAT_V1: &str = ENABLE_ICEBERG_COMPAT_V1_PROPERTY.key();
pub(crate) const ENABLE_ICEBERG_COMPAT_V2: &str = ENABLE_ICEBERG_COMPAT_V2_PROPERTY.key();
pub(crate) const ENABLE_ICEBERG_COMPAT_V3: &str = ENABLE_ICEBERG_COMPAT_V3_PROPERTY.key();
pub(crate) const ENABLE_ICEBERG_NATIVE_V4: &str = ENABLE_ICEBERG_NATIVE_V4_PROPERTY.key();
#[cfg(test)]
pub(crate) const ENABLE_ICEBERG_WRITER_COMPAT_V1: &str =
    ENABLE_ICEBERG_WRITER_COMPAT_V1_PROPERTY.key();
#[cfg(test)]
pub(crate) const ENABLE_ICEBERG_WRITER_COMPAT_V3: &str =
    ENABLE_ICEBERG_WRITER_COMPAT_V3_PROPERTY.key();
#[cfg(test)]
pub(crate) const ENABLE_VARIANT_SHREDDING: &str = ENABLE_VARIANT_SHREDDING_PROPERTY.key();
#[cfg(test)]
pub(crate) const ISOLATION_LEVEL: &str = ISOLATION_LEVEL_PROPERTY.key();
pub(crate) const LOG_RETENTION_DURATION: &str = LOG_RETENTION_DURATION_PROPERTY.key();
pub(crate) const MIN_READER_VERSION: &str = MIN_READER_VERSION_PROPERTY.key();
pub(crate) const MIN_WRITER_VERSION: &str = MIN_WRITER_VERSION_PROPERTY.key();
#[cfg(feature = "declarative-plans")]
pub(crate) const CHECKPOINT_RETENTION_DURATION: &str = CHECKPOINT_RETENTION_DURATION_PROPERTY.key();
#[cfg(test)]
pub(crate) const ENABLE_EXPIRED_LOG_CLEANUP: &str = ENABLE_EXPIRED_LOG_CLEANUP_PROPERTY.key();
#[cfg(test)]
pub(crate) const RANDOMIZE_FILE_PREFIXES: &str = RANDOMIZE_FILE_PREFIXES_PROPERTY.key();
#[cfg(test)]
pub(crate) const RANDOM_PREFIX_LENGTH: &str = RANDOM_PREFIX_LENGTH_PROPERTY.key();
#[cfg(test)]
pub(crate) const SET_TRANSACTION_RETENTION_DURATION: &str =
    SET_TRANSACTION_RETENTION_DURATION_PROPERTY.key();
#[cfg(test)]
pub(crate) const TARGET_FILE_SIZE: &str = TARGET_FILE_SIZE_PROPERTY.key();
#[cfg(test)]
pub(crate) const TUNE_FILE_SIZES_FOR_REWRITES: &str = TUNE_FILE_SIZES_FOR_REWRITES_PROPERTY.key();
pub(crate) const CHECKPOINT_POLICY: &str = CHECKPOINT_POLICY_PROPERTY.key();
pub(crate) const ENABLE_ROW_TRACKING: &str = ENABLE_ROW_TRACKING_PROPERTY.key();
pub(crate) const MATERIALIZED_ROW_ID_COLUMN_NAME: &str =
    MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY.key();
pub(crate) const MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME: &str =
    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY.key();
pub(crate) const ROW_TRACKING_SUSPENDED: &str = ROW_TRACKING_SUSPENDED_PROPERTY.key();
#[cfg(test)]
pub(crate) const PARQUET_FORMAT_VERSION: &str = PARQUET_FORMAT_VERSION_PROPERTY.key();
#[cfg(test)]
pub(crate) const PARQUET_COMPRESSION_CODEC: &str = PARQUET_COMPRESSION_CODEC_PROPERTY.key();
pub(crate) const ENABLE_IN_COMMIT_TIMESTAMPS: &str = ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY.key();
#[cfg(test)]
pub(crate) const IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION: &str =
    IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY.key();
#[cfg(test)]
pub(crate) const IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP: &str =
    IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY.key();
pub(crate) const CHECK_CONSTRAINT_PREFIX: &str = "delta.constraints.";
pub(crate) const FILE_TYPE_WRITE_LOCATION: &str = FILE_TYPE_WRITE_LOCATION_PROPERTY.key();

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

pub(crate) fn check_constraints(configuration: &TableProperties) -> Vec<CheckConstraint> {
    let mut constraints: Vec<_> = configuration
        .iter()
        .filter_map(|(key, value)| {
            strip_check_constraint_prefix(key).map(|name| CheckConstraint {
                name: name.to_owned(),
                raw_sql: value.to_owned(),
            })
        })
        .collect();
    constraints.sort_by(|a, b| (&a.name, &a.raw_sql).cmp(&(&b.name, &b.raw_sql)));
    constraints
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
    use std::num::NonZero;
    use std::time::Duration;

    use rstest::rstest;

    use super::*;
    use crate::expressions::column_name;
    use crate::table_features::ColumnMappingMode;
    use crate::unit_test_utils::{assert_error_source, assert_table_property_error};

    #[test]
    fn test_property_key_constants() {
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

    #[rstest]
    #[case::type_widening(&ENABLE_TYPE_WIDENING_PROPERTY)]
    #[case::iceberg_compat_v1(&ENABLE_ICEBERG_COMPAT_V1_PROPERTY)]
    #[case::iceberg_compat_v2(&ENABLE_ICEBERG_COMPAT_V2_PROPERTY)]
    #[case::iceberg_compat_v3(&ENABLE_ICEBERG_COMPAT_V3_PROPERTY)]
    fn boolean_properties_parse_true_and_false(
        #[case] property: &'static TableProperty<bool>,
        #[values(true, false)] value: bool,
    ) {
        let configuration: HashMap<String, String> =
            HashMap::from([(property.key().to_owned(), value.to_string())]);
        let properties = TableProperties::new(configuration.clone());
        assert_eq!(properties.get(property).unwrap(), Some(value));
    }

    #[rstest]
    #[case::append_only(&APPEND_ONLY_PROPERTY)]
    #[case::iceberg_writer_compat_v1(&ENABLE_ICEBERG_WRITER_COMPAT_V1_PROPERTY)]
    #[case::iceberg_writer_compat_v3(&ENABLE_ICEBERG_WRITER_COMPAT_V3_PROPERTY)]
    #[case::variant_shredding(&ENABLE_VARIANT_SHREDDING_PROPERTY)]
    fn invalid_known_boolean_is_preserved_and_errors_on_access(
        #[case] property: &'static TableProperty<bool>,
    ) {
        let configuration: HashMap<String, String> =
            HashMap::from([(property.key().to_owned(), "wack".to_owned())]);
        let properties = TableProperties::new(configuration.clone());
        let error = properties.get(property).unwrap_err();
        let error = assert_table_property_error::<InvalidBoolean>(&error);
        assert_eq!(error.key, property.key());
        assert_eq!(error.value, "wack");
        assert_eq!(
            assert_error_source::<InvalidBoolean>(error.source.as_ref()),
            &InvalidBoolean
        );
        assert_eq!(HashMap::from(properties.clone()), configuration);
        assert!(properties.unknown_properties().is_empty());
    }

    #[rstest]
    fn invalid_column_mapping_max_column_id_is_preserved_and_errors_on_access(
        #[values("not_a_number", "-5", "1.5")] invalid: &str,
    ) {
        let configuration: HashMap<String, String> =
            HashMap::from([(COLUMN_MAPPING_MAX_COLUMN_ID.to_owned(), invalid.to_owned())]);
        let properties = TableProperties::new(configuration.clone());
        let error = properties
            .get(&COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY)
            .unwrap_err();
        let error = assert_table_property_error::<InvalidPropertyValue>(&error);
        assert_eq!(error.key, COLUMN_MAPPING_MAX_COLUMN_ID);
        assert_eq!(error.value, invalid);
        assert_eq!(HashMap::from(properties.clone()), configuration);
        assert!(properties.unknown_properties().is_empty());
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
        let configuration: HashMap<String, String> =
            HashMap::from([(COLUMN_MAPPING_MODE.to_owned(), value.to_owned())]);
        let properties = TableProperties::new(configuration.clone());
        assert_eq!(
            properties.get(&COLUMN_MAPPING_MODE_PROPERTY).unwrap(),
            Some(expected)
        );
        assert!(properties.unknown_properties().is_empty());
    }

    #[test]
    fn invalid_column_mapping_mode_is_preserved_and_errors_on_access() {
        let configuration: HashMap<String, String> =
            HashMap::from([(COLUMN_MAPPING_MODE.to_owned(), "custom".to_owned())]);
        let properties = TableProperties::new(configuration.clone());
        let error = properties.get(&COLUMN_MAPPING_MODE_PROPERTY).unwrap_err();
        let error = assert_table_property_error::<InvalidPropertyValue>(&error);
        assert_eq!(error.key, COLUMN_MAPPING_MODE);
        assert_eq!(error.value, "custom");
        assert_eq!(HashMap::from(properties.clone()), configuration);
        assert!(properties.unknown_properties().is_empty());
    }

    #[test]
    fn column_mapping_max_column_id_zero_is_valid() {
        let configuration: HashMap<String, String> =
            HashMap::from([(COLUMN_MAPPING_MAX_COLUMN_ID.to_owned(), "0".to_owned())]);
        let properties = TableProperties::new(configuration.clone());
        assert_eq!(
            properties
                .get(&COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY)
                .unwrap(),
            Some(0)
        );
    }

    #[test]
    fn allow_unknown_keys() {
        let configuration: HashMap<String, String> =
            HashMap::from([("unknown_properties".to_owned(), "two words".to_owned())]);
        let properties = TableProperties::new(configuration.clone());
        assert_eq!(properties.unknown_properties(), &configuration);
        assert_eq!(HashMap::from(properties.clone()), configuration);
        properties.validate_known().unwrap();
    }

    #[test]
    fn empty_table_properties_have_no_stored_values() {
        let configuration: HashMap<String, String> = HashMap::new();
        let properties = TableProperties::new(configuration.clone());
        assert!(properties.is_empty());
        assert!(properties.unknown_properties().is_empty());
        assert_eq!(properties.get(&APPEND_ONLY_PROPERTY).unwrap(), None);
        properties.validate_known().unwrap();
    }

    #[test]
    fn typed_access_parses_each_property_from_complete_configuration() {
        // GIVEN: stored properties covering the supported value types.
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
        let configuration: HashMap<String, String> = properties
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect();
        // WHEN: the configuration is audited with the typed definitions.
        let actual = TableProperties::new(configuration.clone());
        actual.validate_known().unwrap();

        // THEN: each getter returns its typed value from the complete configuration.
        assert_eq!(actual.get(&APPEND_ONLY_PROPERTY).unwrap(), Some(true));
        assert_eq!(actual.get(&OPTIMIZE_WRITE_PROPERTY).unwrap(), Some(true));
        assert_eq!(actual.get(&AUTO_COMPACT_PROPERTY).unwrap(), Some(true));
        assert_eq!(
            actual.get(&CHECKPOINT_INTERVAL_PROPERTY).unwrap(),
            Some(NonZero::new(101).unwrap())
        );
        assert_eq!(
            actual
                .get(&CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY)
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            actual
                .get(&CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY)
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&COLUMN_MAPPING_MODE_PROPERTY).unwrap(),
            Some(ColumnMappingMode::Id)
        );
        assert_eq!(
            actual.get(&COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY).unwrap(),
            Some(42)
        );
        assert_eq!(
            actual
                .get(&DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY)
                .unwrap(),
            Some(DataSkippingNumIndexedCols::AllColumns)
        );
        assert_eq!(
            actual.get(&DATA_SKIPPING_STATS_COLUMNS_PROPERTY).unwrap(),
            Some(vec![column_name!("col1"), column_name!("col2")])
        );
        assert_eq!(
            actual
                .get(&DELETED_FILE_RETENTION_DURATION_PROPERTY)
                .unwrap(),
            Some(Duration::new(1, 0))
        );
        assert_eq!(
            actual.get(&ENABLE_CHANGE_DATA_FEED_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&ENABLE_DELETION_VECTORS_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&ENABLE_TYPE_WIDENING_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&ENABLE_ICEBERG_COMPAT_V1_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&ENABLE_ICEBERG_COMPAT_V2_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&ENABLE_ICEBERG_COMPAT_V3_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&ENABLE_ICEBERG_NATIVE_V4_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual
                .get(&ENABLE_ICEBERG_WRITER_COMPAT_V1_PROPERTY)
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            actual
                .get(&ENABLE_ICEBERG_WRITER_COMPAT_V3_PROPERTY)
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            actual.get(&ENABLE_VARIANT_SHREDDING_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&ISOLATION_LEVEL_PROPERTY).unwrap(),
            Some(IsolationLevel::SnapshotIsolation)
        );
        assert_eq!(
            actual.get(&LOG_RETENTION_DURATION_PROPERTY).unwrap(),
            Some(Duration::new(2, 0))
        );
        assert_eq!(
            actual.get(&ENABLE_EXPIRED_LOG_CLEANUP_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&RANDOMIZE_FILE_PREFIXES_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&RANDOM_PREFIX_LENGTH_PROPERTY).unwrap(),
            Some(NonZero::new(1001).unwrap())
        );
        assert_eq!(
            actual
                .get(&SET_TRANSACTION_RETENTION_DURATION_PROPERTY)
                .unwrap(),
            Some(Duration::new(60, 0))
        );
        assert_eq!(
            actual.get(&TARGET_FILE_SIZE_PROPERTY).unwrap(),
            Some(NonZero::new(1_000_000_000).unwrap())
        );
        assert_eq!(
            actual.get(&TUNE_FILE_SIZES_FOR_REWRITES_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual.get(&CHECKPOINT_POLICY_PROPERTY).unwrap(),
            Some(CheckpointPolicy::V2)
        );
        assert_eq!(
            actual.get(&ENABLE_ROW_TRACKING_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual
                .get(&MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY)
                .unwrap(),
            Some("_row-id-col-some_uuid".to_string())
        );
        assert_eq!(
            actual
                .get(&MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY)
                .unwrap(),
            Some("_row-commit-version-col-some_uuid".to_string(),)
        );
        assert_eq!(
            actual.get(&ROW_TRACKING_SUSPENDED_PROPERTY).unwrap(),
            Some(false)
        );
        assert_eq!(
            actual.get(&ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY).unwrap(),
            Some(true)
        );
        assert_eq!(
            actual
                .get(&IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY)
                .unwrap(),
            Some(15)
        );
        assert_eq!(
            actual.get(&PARQUET_FORMAT_VERSION_PROPERTY).unwrap(),
            Some("2.12.0".to_string())
        );
        assert_eq!(
            actual.get(&PARQUET_COMPRESSION_CODEC_PROPERTY).unwrap(),
            Some(ParquetCompressionCodec::Zstd)
        );
        assert_eq!(
            actual
                .get(&IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY)
                .unwrap(),
            Some(1_612_345_678)
        );
        assert_eq!(
            actual.get(&FILE_TYPE_WRITE_LOCATION_PROPERTY).unwrap(),
            Some("_files/p1".to_string())
        );
        assert!(check_constraints(&actual).is_empty());
        assert!(actual.unknown_properties().is_empty());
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

        let configuration: HashMap<String, String> = config
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect();
        let props = TableProperties::new(configuration.clone());
        let parsed_constraints = check_constraints(&props);
        let constraints: Vec<_> = parsed_constraints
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
        assert_eq!(props.unknown_properties(), &expected_unknown);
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
