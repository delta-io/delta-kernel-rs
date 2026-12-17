//! For now we just use simple functions to deserialize table properties from strings. This allows
//! us to relatively simply implement the functionality described in the protocol and expose
//! 'simple' types to the user in the [`TableProperties`] struct. E.g. we can expose a `bool`
//! directly instead of a `BoolConfig` type that we implement `Deserialize` for.
use std::num::NonZero;

use tracing::warn;

use super::interval::parse_interval;
use super::*;
use crate::Result;
use crate::expressions::ColumnName;
use crate::table_features::ColumnMappingMode;

impl TableProperties {
    /// Parses table properties from the key/value pairs in a metadata configuration.
    ///
    /// Unrecognized keys, and recognized non-retention keys whose values fail to parse, are
    /// kept in [`Self::unknown_properties`].
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::ParseIntervalError`] for a malformed or unsupported retention value.
    pub fn try_from_iter<K, V>(unparsed: impl IntoIterator<Item = (K, V)>) -> Result<Self>
    where
        K: AsRef<str> + Into<String>,
        V: AsRef<str> + Into<String>,
    {
        let mut props = Self::default();
        for (key, value) in unparsed {
            let retention = match key.as_ref() {
                DELETED_FILE_RETENTION_DURATION => &mut props.deleted_file_retention_duration,
                LOG_RETENTION_DURATION => &mut props.log_retention_duration,
                SET_TRANSACTION_RETENTION_DURATION => &mut props.set_transaction_retention_duration,
                _ => {
                    if try_parse(&mut props, key.as_ref(), value.as_ref()).is_none() {
                        props.unknown_properties.insert(key.into(), value.into());
                    }
                    continue;
                }
            };
            *retention = Some(parse_interval(value.as_ref(), true).map_err(|source| {
                KernelError::from(ParseIntervalError::InvalidProperty {
                    key: key.into(),
                    value: value.into(),
                    source: Box::new(source),
                })
            })?);
        }
        // The configuration has no defined order, so sort to make equal configurations parse equal.
        props
            .check_constraints
            .sort_by(|a, b| (&a.name, &a.raw_sql).cmp(&(&b.name, &b.raw_sql)));
        Ok(props)
    }
}

// Parses properties whose unrecognized values are passed through to connectors.
fn try_parse(props: &mut TableProperties, k: &str, v: &str) -> Option<()> {
    // Table property key constants are imported via `use super::*` at the top of this file.

    // NOTE!! we do Some(parse(v)?) instead of just parse(v) because we want to return None if the
    // parsing fails. If we simply call 'parse(v)', then we would (incorrectly) return Some(()) and
    // just set the property to None.
    match k {
        APPEND_ONLY => props.append_only = Some(parse_bool(v)?),
        AUTO_COMPACT => props.auto_compact = Some(parse_bool(v)?),
        OPTIMIZE_WRITE => props.optimize_write = Some(parse_bool(v)?),
        CHECKPOINT_INTERVAL => props.checkpoint_interval = Some(parse_positive_int(v)?),
        CHECKPOINT_WRITE_STATS_AS_JSON => {
            props.checkpoint_write_stats_as_json = Some(parse_bool(v)?)
        }
        CHECKPOINT_WRITE_STATS_AS_STRUCT => {
            props.checkpoint_write_stats_as_struct = Some(parse_bool(v)?)
        }
        COLUMN_MAPPING_MODE => {
            props.column_mapping_mode = Some(ColumnMappingMode::try_from(v).ok()?)
        }
        COLUMN_MAPPING_MAX_COLUMN_ID => {
            props.column_mapping_max_column_id = Some(parse_non_negative(v)?)
        }
        DATA_SKIPPING_NUM_INDEXED_COLS => {
            props.data_skipping_num_indexed_cols = DataSkippingNumIndexedCols::try_from(v).ok()
        }
        DATA_SKIPPING_STATS_COLUMNS => {
            props.data_skipping_stats_columns = Some(parse_column_names(v)?)
        }
        ENABLE_CHANGE_DATA_FEED => props.enable_change_data_feed = Some(parse_bool(v)?),
        ENABLE_DELETION_VECTORS => props.enable_deletion_vectors = Some(parse_bool(v)?),
        ENABLE_TYPE_WIDENING => props.enable_type_widening = Some(parse_bool(v)?),
        ENABLE_ICEBERG_COMPAT_V1 => props.enable_iceberg_compat_v1 = Some(parse_bool(v)?),
        ENABLE_ICEBERG_COMPAT_V2 => props.enable_iceberg_compat_v2 = Some(parse_bool(v)?),
        ENABLE_ICEBERG_COMPAT_V3 => props.enable_iceberg_compat_v3 = Some(parse_bool(v)?),
        ENABLE_ICEBERG_NATIVE_V4 => props.enable_iceberg_native_v4 = Some(parse_bool(v)?),
        ENABLE_ICEBERG_WRITER_COMPAT_V1 => {
            props.enable_iceberg_writer_compat_v1 = Some(parse_bool(v)?)
        }
        ENABLE_ICEBERG_WRITER_COMPAT_V3 => {
            props.enable_iceberg_writer_compat_v3 = Some(parse_bool(v)?)
        }
        ENABLE_VARIANT_SHREDDING => props.enable_variant_shredding = Some(parse_bool(v)?),
        ISOLATION_LEVEL => props.isolation_level = IsolationLevel::try_from(v).ok(),
        ENABLE_EXPIRED_LOG_CLEANUP => props.enable_expired_log_cleanup = Some(parse_bool(v)?),
        RANDOMIZE_FILE_PREFIXES => props.randomize_file_prefixes = Some(parse_bool(v)?),
        RANDOM_PREFIX_LENGTH => props.random_prefix_length = Some(parse_positive_int(v)?),
        TARGET_FILE_SIZE => props.target_file_size = Some(parse_positive_int(v)?),
        TUNE_FILE_SIZES_FOR_REWRITES => props.tune_file_sizes_for_rewrites = Some(parse_bool(v)?),
        CHECKPOINT_POLICY => props.checkpoint_policy = CheckpointPolicy::try_from(v).ok(),
        ENABLE_ROW_TRACKING => props.enable_row_tracking = Some(parse_bool(v)?),
        MATERIALIZED_ROW_ID_COLUMN_NAME => {
            props.materialized_row_id_column_name = Some(v.to_string())
        }
        MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME => {
            props.materialized_row_commit_version_column_name = Some(v.to_string())
        }
        ROW_TRACKING_SUSPENDED => props.row_tracking_suspended = Some(parse_bool(v)?),
        PARQUET_FORMAT_VERSION => props.parquet_format_version = Some(v.to_string()),
        FILE_TYPE_WRITE_LOCATION => props.file_type_write_location = Some(v.to_string()),
        PARQUET_COMPRESSION_CODEC => {
            // Preserve unrecognized codecs in `unknown_properties` so connectors can fall back
            // themselves.
            props.parquet_compression_codec = Some(ParquetCompressionCodec::try_from(v).ok()?)
        }
        ENABLE_IN_COMMIT_TIMESTAMPS => props.enable_in_commit_timestamps = Some(parse_bool(v)?),
        IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION => {
            props.in_commit_timestamp_enablement_version = Some(parse_non_negative(v)?)
        }
        IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP => {
            props.in_commit_timestamp_enablement_timestamp = Some(parse_non_negative(v)?)
        }
        _ => {
            let name = strip_check_constraint_prefix(k)?;
            props.check_constraints.push(CheckConstraint {
                name: name.to_string(),
                raw_sql: v.to_string(),
            });
        }
    }
    Some(())
}

/// Deserialize a string representing a positive (> 0) integer into an `Option<u64>`. Returns `Some`
/// if successfully parses, and `None` otherwise.
pub(crate) fn parse_positive_int(s: &str) -> Option<NonZero<u64>> {
    // parse as non-negative and verify the result is non-zero
    NonZero::new(parse_non_negative(s)?)
}

/// Deserialize a string representing a non-negative integer into an `Option<u64>`. Returns `Some`
/// if successfully parses, and `None` otherwise.
pub(crate) fn parse_non_negative<T>(s: &str) -> Option<T>
where
    i64: TryInto<T>,
{
    // parse to i64 since java doesn't even allow u64
    let n: i64 = s.parse().ok().filter(|&i| i >= 0)?;
    n.try_into().ok()
}

/// Deserialize a string representing a boolean into an `Option<bool>`. Returns `Some` if
/// successfully parses, and `None` otherwise.
pub(crate) fn parse_bool(s: &str) -> Option<bool> {
    match s {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}

/// Deserialize a comma-separated list of column names into an `Option<Vec<ColumnName>>`. Returns
/// `Some` if successfully parses, and `None` otherwise.
pub(crate) fn parse_column_names(s: &str) -> Option<Vec<ColumnName>> {
    ColumnName::parse_column_name_list(s)
        .inspect_err(|e| warn!("column name list failed to parse: {e}"))
        .ok()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ParquetCompressionCodec::*;
    use rstest::rstest;

    use super::*;

    #[test]
    fn test_parse_bool() {
        assert!(parse_bool("true").unwrap());
        assert!(!parse_bool("false").unwrap());
        assert_eq!(parse_bool("whatever"), None);
    }

    #[test]
    fn test_parse_int() {
        assert_eq!(parse_positive_int("12").unwrap().get(), 12);
        assert_eq!(parse_positive_int("0"), None);
        assert_eq!(parse_positive_int("-12"), None);
        assert_eq!(parse_non_negative::<u64>("12").unwrap(), 12);
        assert_eq!(parse_non_negative::<u64>("0").unwrap(), 0);
        assert_eq!(parse_non_negative::<u64>("-12"), None);
        assert_eq!(parse_non_negative::<i64>("12").unwrap(), 12);
        assert_eq!(parse_non_negative::<i64>("0").unwrap(), 0);
        assert_eq!(parse_non_negative::<i64>("-12"), None);
    }

    #[rstest]
    #[case::compound("interval 40 days 1 hour", Duration::from_secs(40 * 86_400 + 3_600))]
    #[case::signed("interval 8 days -1 hour", Duration::from_secs(8 * 86_400 - 3_600))]
    #[case::prefixless("2 weeks", Duration::from_secs(14 * 86_400))]
    #[case::nanoseconds("interval 5 nanoseconds", Duration::from_nanos(5))]
    #[case::compound_nanoseconds("interval 1 day 1 nanosecond", Duration::new(86_400, 1))]
    #[case::signed_nanoseconds("1 microsecond -999 nanoseconds", Duration::from_nanos(1))]
    #[case::uppercase_nanoseconds("INTERVAL 5 NANOSECONDS", Duration::from_nanos(5))]
    #[case::fractional_seconds("interval 0.0000011 seconds", Duration::from_micros(1))]
    #[case::large_weeks("interval 100000000 weeks", Duration::from_secs(700_000_000 * 86_400))]
    fn parses_stored_retention_properties(#[case] input: &str, #[case] expected: Duration) {
        let keys = [
            DELETED_FILE_RETENTION_DURATION,
            LOG_RETENTION_DURATION,
            SET_TRANSACTION_RETENTION_DURATION,
        ];
        let properties = TableProperties::try_from_iter(keys.map(|key| (key, input))).unwrap();
        assert_eq!(properties.deleted_file_retention_duration, Some(expected));
        assert_eq!(properties.log_retention_duration, Some(expected));
        assert_eq!(
            properties.set_transaction_retention_duration,
            Some(expected)
        );
        assert!(properties.unknown_properties.is_empty());
    }

    #[test]
    fn test_parse_compression_codec_accepts_all_variants_case_insensitively() {
        for (input, expected) in [
            ("uncompressed", Uncompressed),
            ("UNCOMPRESSED", Uncompressed),
            ("UnCoMpReSsEd", Uncompressed),
            ("none", Uncompressed),
            ("NONE", Uncompressed),
            ("nOnE", Uncompressed),
            ("snappy", Snappy),
            ("SNAPPY", Snappy),
            ("sNaPpY", Snappy),
            ("gzip", Gzip),
            ("GZIP", Gzip),
            ("gZiP", Gzip),
            ("lz4", Lz4),
            ("LZ4", Lz4),
            ("lZ4", Lz4),
            ("lz4_raw", Lz4Raw),
            ("LZ4_RAW", Lz4Raw),
            ("Lz4_Raw", Lz4Raw),
            ("zstd", Zstd),
            ("ZSTD", Zstd),
            ("zStD", Zstd),
        ] {
            let props =
                TableProperties::try_from_iter([(PARQUET_COMPRESSION_CODEC, input)]).unwrap();
            assert_eq!(props.parquet_compression_codec, Some(expected), "{input}");
            assert!(props.unknown_properties.is_empty(), "{input}");
        }
    }

    #[rstest]
    fn test_parse_compression_codec_unknown_falls_through_to_unknown_properties(
        #[values("brotli", "BROTLI", "lzo", "LZO", "foobar")] codec: &str,
    ) {
        let props = TableProperties::try_from_iter([(PARQUET_COMPRESSION_CODEC, codec)]).unwrap();
        assert_eq!(props.parquet_compression_codec, None);
        assert_eq!(
            props.unknown_properties.get(PARQUET_COMPRESSION_CODEC),
            Some(&codec.to_string())
        );
    }

    #[test]
    fn test_compression_codec_round_trips_to_canonical_protocol_string() {
        // Each variant must Display-format to its Delta-protocol canonical name (lowercased,
        // snake_case). The `Uncompressed` variant has `none` as a parser-only alias; its
        // canonical output is `uncompressed`.
        for (variant, expected) in [
            (Zstd, "zstd"),
            (Uncompressed, "uncompressed"),
            (Snappy, "snappy"),
            (Gzip, "gzip"),
            (Lz4, "lz4"),
            (Lz4Raw, "lz4_raw"),
        ] {
            assert_eq!(variant.to_string(), expected);
            assert_eq!(<&'static str>::from(variant), expected);
            // And the canonical string parses back to the same variant.
            assert_eq!(
                ParquetCompressionCodec::try_from(expected).unwrap(),
                variant
            );
        }
    }

    #[test]
    fn test_compression_codec_or_default_falls_back_to_zstd_when_absent() {
        // Absent: applies the spec-recommended Zstd fallback.
        let props = TableProperties::default();
        assert_eq!(props.compression_codec_or_default(), Zstd);

        // Present: returns the parsed value as-is.
        let props =
            TableProperties::try_from_iter([(PARQUET_COMPRESSION_CODEC, "snappy")]).unwrap();
        assert_eq!(props.compression_codec_or_default(), Snappy);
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
    fn test_parse_isolation_level_ignores_only_letter_case(
        #[case] value: &str,
        #[case] expected: Option<IsolationLevel>,
    ) {
        let props = TableProperties::try_from_iter([(ISOLATION_LEVEL, value)]).unwrap();
        assert_eq!(props.isolation_level, expected);
    }
}
