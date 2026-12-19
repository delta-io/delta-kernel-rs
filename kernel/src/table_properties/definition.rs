//! Typed definitions and parsers for individual table properties.
//!
//! Property parsers validate individual values; consumers enforce cross-property and operation
//! requirements. Retention definitions reject explicit nanosecond units. String-valued properties
//! return owned values. A feature-enablement default does not imply protocol support.

use std::convert::Infallible;
use std::num::NonZero;
use std::time::Duration;

use super::deserialize::{parse_bool, parse_column_names, parse_non_negative, parse_positive_int};
use super::interval::{ParseIntervalError, parse_interval};
use super::{
    CheckpointPolicy, DataSkippingNumIndexedCols, IsolationLevel, ParquetCompressionCodec,
};
use crate::expressions::ColumnName;
use crate::table_features::ColumnMappingMode;

/// A typed property definition with its canonical key, parser, and optional default.
///
/// The parser validates a single value. Cross-property and operation-specific checks remain the
/// responsibility of the operation using the value.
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

/// A value that is not a supported boolean literal.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("expected a boolean")]
pub struct InvalidBoolean;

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
    use rstest::rstest;

    use super::*;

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

    #[rstest]
    #[case("interval 1 day 2 hours", Some(Duration::from_secs(26 * 60 * 60)))]
    #[case("interval 1000 nanoseconds", None)]
    #[case("interval 1 microsecond -1000 nanoseconds", None)]
    #[case("interval 1 day junk", None)]
    fn strict_retention_parser(#[case] raw: &str, #[case] expected: Option<Duration>) {
        let result = LOG_RETENTION.parse(raw);
        match expected {
            Some(duration) => assert_eq!(result.unwrap(), duration),
            None => assert!(result.is_err()),
        }
    }

    #[test]
    fn all_known_definitions_have_valid_parsers_and_defaults() {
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

    fn assert_definition<T: std::fmt::Debug, E: std::fmt::Debug>(
        property: &TableProperty<T, E>,
        key: &str,
        valid: &str,
        invalid: Option<&str>,
        has_default: bool,
    ) {
        assert_eq!(property.key(), key);
        assert_eq!(property.raw_default().is_some(), has_default, "{key}");
        assert!(property.parse(valid).is_ok(), "{key}: {valid}");
        if let Some(default) = property.raw_default() {
            assert!(property.parse(default).is_ok(), "{key}: {default}");
        }
        if let Some(invalid) = invalid {
            assert!(property.parse(invalid).is_err(), "{key}: {invalid}");
        }
    }
}
