//! Built-in Delta property definitions and known-key validation.
//!
//! Typed default constructors preserve Kernel's property-accessor values. They run only for
//! absent keys, without parsing or caching. An absent default leaves consumers to derive a
//! value or apply their own fallback. Stored-key recognition includes readable properties
//! that property setters do not accept.

use std::collections::HashSet;
use std::num::NonZero;
use std::sync::LazyLock;
use std::time::Duration;

use super::collection::TableProperties;
use super::definition::{
    TableProperty, parse_boolean, parse_checkpoint_policy, parse_column_list,
    parse_column_mapping_mode, parse_compression_codec, parse_indexed_columns,
    parse_isolation_level, parse_nonnegative_i64, parse_nonnegative_u64,
    parse_parquet_format_version, parse_positive, parse_property_value, parse_protocol_version,
    parse_retention_interval, parse_string,
};
use super::{
    CHECK_CONSTRAINT_PREFIX, CheckpointPolicy, DataSkippingNumIndexedCols, IsolationLevel,
    ParquetCompressionCodec,
};
use crate::Result;
use crate::expressions::ColumnName;
use crate::table_features::ColumnMappingMode;

/// Definition of `delta.appendOnly`.
pub static APPEND_ONLY_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.appendOnly",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.autoOptimize.autoCompact`.
pub static AUTO_COMPACT_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.autoOptimize.autoCompact",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.autoOptimize.optimizeWrite`.
pub static OPTIMIZE_WRITE_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.autoOptimize.optimizeWrite",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.checkpointInterval`.
pub static CHECKPOINT_INTERVAL_PROPERTY: TableProperty<NonZero<u64>> = TableProperty::new(
    "delta.checkpointInterval",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_positive),
);

/// Definition of `delta.checkpoint.writeStatsAsJson`.
pub static CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.checkpoint.writeStatsAsJson",
    /* default */ || Some(true),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.checkpoint.writeStatsAsStruct`.
pub static CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.checkpoint.writeStatsAsStruct",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.columnMapping.mode`.
pub static COLUMN_MAPPING_MODE_PROPERTY: TableProperty<ColumnMappingMode> = TableProperty::new(
    "delta.columnMapping.mode",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_column_mapping_mode),
);

/// Definition of `delta.columnMapping.maxColumnId`.
pub static COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY: TableProperty<i64> = TableProperty::new(
    "delta.columnMapping.maxColumnId",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_nonnegative_i64),
);

/// Definition of `delta.dataSkippingNumIndexedCols`.
pub static DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY: TableProperty<DataSkippingNumIndexedCols> =
    TableProperty::new(
        "delta.dataSkippingNumIndexedCols",
        /* default */ || Some(DataSkippingNumIndexedCols::NumColumns(32)),
        |raw| parse_property_value(raw, parse_indexed_columns),
    );

/// Definition of `delta.dataSkippingStatsColumns`.
pub static DATA_SKIPPING_STATS_COLUMNS_PROPERTY: TableProperty<Vec<ColumnName>> =
    TableProperty::new(
        "delta.dataSkippingStatsColumns",
        /* default */ || None,
        |raw| parse_property_value(raw, parse_column_list),
    );

/// Definition of `delta.deletedFileRetentionDuration`.
///
/// Its value parser rejects explicit nanosecond units.
pub static DELETED_FILE_RETENTION_DURATION_PROPERTY: TableProperty<Duration> = TableProperty::new(
    "delta.deletedFileRetentionDuration",
    /* default */ || Some(Duration::from_secs(7 * 86_400)),
    |raw| parse_property_value(raw, parse_retention_interval),
);

/// Definition of `delta.enableChangeDataFeed`.
pub static ENABLE_CHANGE_DATA_FEED_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableChangeDataFeed",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.enableDeletionVectors`.
pub static ENABLE_DELETION_VECTORS_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableDeletionVectors",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.enableTypeWidening`.
pub static ENABLE_TYPE_WIDENING_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableTypeWidening",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.enableIcebergCompatV1`.
pub static ENABLE_ICEBERG_COMPAT_V1_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableIcebergCompatV1",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.enableIcebergCompatV2`.
pub static ENABLE_ICEBERG_COMPAT_V2_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableIcebergCompatV2",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.enableIcebergCompatV3`.
pub static ENABLE_ICEBERG_COMPAT_V3_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableIcebergCompatV3",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.enableIcebergNativeV4`.
pub static ENABLE_ICEBERG_NATIVE_V4_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableIcebergNativeV4",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.enableIcebergWriterCompatV1`.
pub static ENABLE_ICEBERG_WRITER_COMPAT_V1_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableIcebergWriterCompatV1",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.enableIcebergWriterCompatV3`.
pub static ENABLE_ICEBERG_WRITER_COMPAT_V3_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableIcebergWriterCompatV3",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.enableVariantShredding`.
pub static ENABLE_VARIANT_SHREDDING_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableVariantShredding",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.isolationLevel`.
pub static ISOLATION_LEVEL_PROPERTY: TableProperty<IsolationLevel> = TableProperty::new(
    "delta.isolationLevel",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_isolation_level),
);

/// Definition of `delta.logRetentionDuration`.
///
/// Its value parser rejects explicit nanosecond units.
pub static LOG_RETENTION_DURATION_PROPERTY: TableProperty<Duration> = TableProperty::new(
    "delta.logRetentionDuration",
    /* default */ || Some(Duration::from_secs(30 * 86_400)),
    |raw| parse_property_value(raw, parse_retention_interval),
);

/// Definition of `delta.enableExpiredLogCleanup`.
pub static ENABLE_EXPIRED_LOG_CLEANUP_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableExpiredLogCleanup",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.randomizeFilePrefixes`.
pub static RANDOMIZE_FILE_PREFIXES_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.randomizeFilePrefixes",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.randomPrefixLength`.
pub static RANDOM_PREFIX_LENGTH_PROPERTY: TableProperty<NonZero<u64>> = TableProperty::new(
    "delta.randomPrefixLength",
    /* default */ || NonZero::new(2),
    |raw| parse_property_value(raw, parse_positive),
);

/// Definition of `delta.setTransactionRetentionDuration`.
///
/// Its value parser rejects explicit nanosecond units.
pub static SET_TRANSACTION_RETENTION_DURATION_PROPERTY: TableProperty<Duration> =
    TableProperty::new(
        "delta.setTransactionRetentionDuration",
        /* default */ || None,
        |raw| parse_property_value(raw, parse_retention_interval),
    );

/// Definition of `delta.targetFileSize`.
pub static TARGET_FILE_SIZE_PROPERTY: TableProperty<NonZero<u64>> = TableProperty::new(
    "delta.targetFileSize",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_positive),
);

/// Definition of `delta.tuneFileSizesForRewrites`.
pub static TUNE_FILE_SIZES_FOR_REWRITES_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.tuneFileSizesForRewrites",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.checkpointPolicy`.
pub static CHECKPOINT_POLICY_PROPERTY: TableProperty<CheckpointPolicy> = TableProperty::new(
    "delta.checkpointPolicy",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_checkpoint_policy),
);

/// Definition of `delta.enableRowTracking`.
pub static ENABLE_ROW_TRACKING_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableRowTracking",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.rowTracking.materializedRowIdColumnName`.
pub static MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY: TableProperty<String> = TableProperty::new(
    "delta.rowTracking.materializedRowIdColumnName",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_string),
);

/// Definition of `delta.rowTracking.materializedRowCommitVersionColumnName`.
pub static MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY: TableProperty<String> =
    TableProperty::new(
        "delta.rowTracking.materializedRowCommitVersionColumnName",
        /* default */ || None,
        |raw| parse_property_value(raw, parse_string),
    );

/// Definition of `delta.rowTrackingSuspended`.
pub static ROW_TRACKING_SUSPENDED_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.rowTrackingSuspended",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.parquet.format.version`.
pub static PARQUET_FORMAT_VERSION_PROPERTY: TableProperty<String> = TableProperty::new(
    "delta.parquet.format.version",
    /* default */ || Some("1.0.0".to_owned()),
    |raw| parse_property_value(raw, parse_parquet_format_version),
);

/// Definition of `delta.parquet.compression.codec`.
pub static PARQUET_COMPRESSION_CODEC_PROPERTY: TableProperty<ParquetCompressionCodec> =
    TableProperty::new(
        "delta.parquet.compression.codec",
        /* default */ || Some(ParquetCompressionCodec::Zstd),
        |raw| parse_property_value(raw, parse_compression_codec),
    );

/// Definition of `delta.enableInCommitTimestamps`.
pub static ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY: TableProperty<bool> = TableProperty::new(
    "delta.enableInCommitTimestamps",
    /* default */ || Some(false),
    |raw| parse_property_value(raw, parse_boolean),
);

/// Definition of `delta.inCommitTimestampEnablementVersion`.
pub static IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY: TableProperty<u64> = TableProperty::new(
    "delta.inCommitTimestampEnablementVersion",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_nonnegative_u64),
);

/// Definition of `delta.inCommitTimestampEnablementTimestamp`.
pub static IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY: TableProperty<i64> =
    TableProperty::new(
        "delta.inCommitTimestampEnablementTimestamp",
        /* default */ || None,
        |raw| parse_property_value(raw, parse_nonnegative_i64),
    );

/// Definition of `delta.fileType.writeLocation`.
pub static FILE_TYPE_WRITE_LOCATION_PROPERTY: TableProperty<String> = TableProperty::new(
    "delta.fileType.writeLocation",
    /* default */ || Some("_files".to_owned()),
    |raw| parse_property_value(raw, parse_string),
);

/// Definition of `delta.checkpointRetentionDuration`, used in log diagnostics.
///
/// Its value parser rejects explicit nanosecond units.
pub static CHECKPOINT_RETENTION_DURATION_PROPERTY: TableProperty<Duration> = TableProperty::new(
    "delta.checkpointRetentionDuration",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_retention_interval),
);

/// Definition of the `delta.minReaderVersion` protocol-construction setting.
///
/// The effective version is stored in the protocol, rather than metadata configuration.
/// Protocol-derived property listings expose it as a string. Protocol compatibility is
/// checked separately.
pub static MIN_READER_VERSION_PROPERTY: TableProperty<i32> = TableProperty::new(
    "delta.minReaderVersion",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_protocol_version),
);

/// Definition of the `delta.minWriterVersion` protocol-construction setting.
///
/// The effective version is stored in the protocol, rather than metadata configuration.
/// Protocol-derived property listings expose it as a string. Protocol compatibility is
/// checked separately.
pub static MIN_WRITER_VERSION_PROPERTY: TableProperty<i32> = TableProperty::new(
    "delta.minWriterVersion",
    /* default */ || None,
    |raw| parse_property_value(raw, parse_protocol_version),
);

// Keep classification and full-property audits in sync with the same definitions.
macro_rules! stored_properties {
    ($callback:ident) => {
        $callback!(
            APPEND_ONLY_PROPERTY,
            AUTO_COMPACT_PROPERTY,
            OPTIMIZE_WRITE_PROPERTY,
            CHECKPOINT_INTERVAL_PROPERTY,
            CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY,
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
            LOG_RETENTION_DURATION_PROPERTY,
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
            CHECKPOINT_RETENTION_DURATION_PROPERTY,
        )
    };
}

macro_rules! known_keys {
    ($($property:ident),* $(,)?) => {
        HashSet::from([$($property.key()),*])
    };
}

pub(super) fn is_known_stored_property(key: &str) -> bool {
    static KEYS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| stored_properties!(known_keys));
    KEYS.contains(key) || key.starts_with(CHECK_CONSTRAINT_PREFIX)
}

pub(super) fn validate_known_properties(properties: &TableProperties) -> Result<()> {
    macro_rules! validate {
            ($($property:ident),* $(,)?) => {
                $(properties.get(&$property)?;)*
            };
        }
    stored_properties!(validate);
    Ok(())
}

#[cfg(test)]
mod tests;
