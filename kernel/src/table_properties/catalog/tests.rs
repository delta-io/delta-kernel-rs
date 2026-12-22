use std::collections::HashMap;
use std::fmt::Debug;
use std::result::Result as StdResult;

use ParquetCompressionCodec::{Gzip, Lz4, Lz4Raw, Snappy, Uncompressed, Zstd};
use rstest::rstest;

use super::*;
use crate::table_properties::{
    CHECKPOINT_WRITE_STATS_AS_JSON, InvalidBoolean, InvalidPropertyValue, LOG_RETENTION_DURATION,
    ParseIntervalError,
};
use crate::unit_test_utils::{assert_error_source, assert_table_property_error};
use crate::{Error, KernelError};

#[rstest]
#[case::append_only(|| assert_definition(
    &APPEND_ONLY_PROPERTY,
    "delta.appendOnly",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::auto_compact(|| assert_definition(
    &AUTO_COMPACT_PROPERTY,
    "delta.autoOptimize.autoCompact",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ None,
))]
#[case::optimize_write(|| assert_definition(
    &OPTIMIZE_WRITE_PROPERTY,
    "delta.autoOptimize.optimizeWrite",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ None,
))]
#[case::checkpoint_interval(|| assert_definition(
    &CHECKPOINT_INTERVAL_PROPERTY,
    "delta.checkpointInterval",
    ("7", NonZero::new(7).unwrap()),
    /* invalid */ Some("0"),
    /* default */ None,
))]
#[case::checkpoint_write_stats_as_json(|| assert_definition(
    &CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY,
    "delta.checkpoint.writeStatsAsJson",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(true),
))]
#[case::checkpoint_write_stats_as_struct(|| assert_definition(
    &CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY,
    "delta.checkpoint.writeStatsAsStruct",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::column_mapping_mode(|| assert_definition(
    &COLUMN_MAPPING_MODE_PROPERTY,
    "delta.columnMapping.mode",
    ("name", ColumnMappingMode::Name),
    /* invalid */ Some("bogus"),
    /* default */ None,
))]
#[case::column_mapping_max_column_id(|| assert_definition(
    &COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY,
    "delta.columnMapping.maxColumnId",
    ("0", 0),
    /* invalid */ Some("-1"),
    /* default */ None,
))]
#[case::data_skipping_num_indexed_cols(|| assert_definition(
    &DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY,
    "delta.dataSkippingNumIndexedCols",
    ("-1", DataSkippingNumIndexedCols::AllColumns),
    /* invalid */ Some("-2"),
    /* default */ Some(DataSkippingNumIndexedCols::NumColumns(32)),
))]
#[case::data_skipping_stats_columns(|| assert_definition(
    &DATA_SKIPPING_STATS_COLUMNS_PROPERTY,
    "delta.dataSkippingStatsColumns",
    ("a,b", vec![ColumnName::new(["a"]), ColumnName::new(["b"])]),
    /* invalid */ Some("`unterminated"),
    /* default */ None,
))]
#[case::deleted_file_retention_duration(|| assert_definition(
    &DELETED_FILE_RETENTION_DURATION_PROPERTY,
    "delta.deletedFileRetentionDuration",
    ("interval 7 days", Duration::from_secs(7 * 86_400)),
    /* invalid */ Some("1000 nanoseconds"),
    /* default */ Some(Duration::from_secs(7 * 86_400)),
))]
#[case::enable_change_data_feed(|| assert_definition(
    &ENABLE_CHANGE_DATA_FEED_PROPERTY,
    "delta.enableChangeDataFeed",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::enable_deletion_vectors(|| assert_definition(
    &ENABLE_DELETION_VECTORS_PROPERTY,
    "delta.enableDeletionVectors",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::enable_type_widening(|| assert_definition(
    &ENABLE_TYPE_WIDENING_PROPERTY,
    "delta.enableTypeWidening",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::enable_iceberg_compat_v1(|| assert_definition(
    &ENABLE_ICEBERG_COMPAT_V1_PROPERTY,
    "delta.enableIcebergCompatV1",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::enable_iceberg_compat_v2(|| assert_definition(
    &ENABLE_ICEBERG_COMPAT_V2_PROPERTY,
    "delta.enableIcebergCompatV2",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::enable_iceberg_compat_v3(|| assert_definition(
    &ENABLE_ICEBERG_COMPAT_V3_PROPERTY,
    "delta.enableIcebergCompatV3",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::enable_iceberg_native_v4(|| assert_definition(
    &ENABLE_ICEBERG_NATIVE_V4_PROPERTY,
    "delta.enableIcebergNativeV4",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::enable_iceberg_writer_compat_v1(|| assert_definition(
    &ENABLE_ICEBERG_WRITER_COMPAT_V1_PROPERTY,
    "delta.enableIcebergWriterCompatV1",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ None,
))]
#[case::enable_iceberg_writer_compat_v3(|| assert_definition(
    &ENABLE_ICEBERG_WRITER_COMPAT_V3_PROPERTY,
    "delta.enableIcebergWriterCompatV3",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ None,
))]
#[case::enable_variant_shredding(|| assert_definition(
    &ENABLE_VARIANT_SHREDDING_PROPERTY,
    "delta.enableVariantShredding",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::isolation_level(|| assert_definition(
    &ISOLATION_LEVEL_PROPERTY,
    "delta.isolationLevel",
    ("Serializable", IsolationLevel::Serializable),
    /* invalid */ Some("bogus"),
    /* default */ None,
))]
#[case::log_retention_duration(|| assert_definition(
    &LOG_RETENTION_DURATION_PROPERTY,
    "delta.logRetentionDuration",
    ("interval 7 days", Duration::from_secs(7 * 86_400)),
    /* invalid */ Some("1000 nanoseconds"),
    /* default */ Some(Duration::from_secs(30 * 86_400)),
))]
#[case::enable_expired_log_cleanup(|| assert_definition(
    &ENABLE_EXPIRED_LOG_CLEANUP_PROPERTY,
    "delta.enableExpiredLogCleanup",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ None,
))]
#[case::randomize_file_prefixes(|| assert_definition(
    &RANDOMIZE_FILE_PREFIXES_PROPERTY,
    "delta.randomizeFilePrefixes",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::random_prefix_length(|| assert_definition(
    &RANDOM_PREFIX_LENGTH_PROPERTY,
    "delta.randomPrefixLength",
    ("7", NonZero::new(7).unwrap()),
    /* invalid */ Some("0"),
    /* default */ Some(NonZero::new(2).unwrap()),
))]
#[case::set_transaction_retention_duration(|| assert_definition(
    &SET_TRANSACTION_RETENTION_DURATION_PROPERTY,
    "delta.setTransactionRetentionDuration",
    ("interval 7 days", Duration::from_secs(7 * 86_400)),
    /* invalid */ Some("1000 nanoseconds"),
    /* default */ None,
))]
#[case::target_file_size(|| assert_definition(
    &TARGET_FILE_SIZE_PROPERTY,
    "delta.targetFileSize",
    ("7", NonZero::new(7).unwrap()),
    /* invalid */ Some("0"),
    /* default */ None,
))]
#[case::tune_file_sizes_for_rewrites(|| assert_definition(
    &TUNE_FILE_SIZES_FOR_REWRITES_PROPERTY,
    "delta.tuneFileSizesForRewrites",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ None,
))]
#[case::checkpoint_policy(|| assert_definition(
    &CHECKPOINT_POLICY_PROPERTY,
    "delta.checkpointPolicy",
    ("classic", CheckpointPolicy::Classic),
    /* invalid */ Some("bogus"),
    /* default */ None,
))]
#[case::enable_row_tracking(|| assert_definition(
    &ENABLE_ROW_TRACKING_PROPERTY,
    "delta.enableRowTracking",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::materialized_row_id_column_name(|| assert_definition(
    &MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY,
    "delta.rowTracking.materializedRowIdColumnName",
    ("value", "value".to_owned()),
    /* invalid */ None,
    /* default */ None,
))]
#[case::materialized_row_commit_version_column_name(|| assert_definition(
    &MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY,
    "delta.rowTracking.materializedRowCommitVersionColumnName",
    ("value", "value".to_owned()),
    /* invalid */ None,
    /* default */ None,
))]
#[case::row_tracking_suspended(|| assert_definition(
    &ROW_TRACKING_SUSPENDED_PROPERTY,
    "delta.rowTrackingSuspended",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::parquet_format_version(|| assert_definition(
    &PARQUET_FORMAT_VERSION_PROPERTY,
    "delta.parquet.format.version",
    ("2.12.0", "2.12.0".to_owned()),
    /* invalid */ Some("3.0.0"),
    /* default */ Some("1.0.0".to_owned()),
))]
#[case::parquet_compression_codec(|| assert_definition(
    &PARQUET_COMPRESSION_CODEC_PROPERTY,
    "delta.parquet.compression.codec",
    ("none", ParquetCompressionCodec::Uncompressed),
    /* invalid */ Some("bogus"),
    /* default */ Some(ParquetCompressionCodec::Zstd),
))]
#[case::enable_in_commit_timestamps(|| assert_definition(
    &ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY,
    "delta.enableInCommitTimestamps",
    ("TrUe", true),
    /* invalid */ Some("not-a-boolean"),
    /* default */ Some(false),
))]
#[case::in_commit_timestamp_enablement_version(|| assert_definition(
    &IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY,
    "delta.inCommitTimestampEnablementVersion",
    ("0", 0),
    /* invalid */ Some("-1"),
    /* default */ None,
))]
#[case::in_commit_timestamp_enablement_timestamp(|| assert_definition(
    &IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY,
    "delta.inCommitTimestampEnablementTimestamp",
    ("0", 0),
    /* invalid */ Some("-1"),
    /* default */ None,
))]
#[case::file_type_write_location(|| assert_definition(
    &FILE_TYPE_WRITE_LOCATION_PROPERTY,
    "delta.fileType.writeLocation",
    ("value", "value".to_owned()),
    /* invalid */ None,
    /* default */ Some("_files".to_owned()),
))]
#[case::checkpoint_retention_duration(|| assert_definition(
    &CHECKPOINT_RETENTION_DURATION_PROPERTY,
    "delta.checkpointRetentionDuration",
    ("interval 7 days", Duration::from_secs(7 * 86_400)),
    /* invalid */ Some("1000 nanoseconds"),
    /* default */ None,
))]
#[case::min_reader_version(|| assert_definition(
    &MIN_READER_VERSION_PROPERTY,
    "delta.minReaderVersion",
    ("1", 1),
    /* invalid */ Some("x"),
    /* default */ None,
))]
#[case::min_writer_version(|| assert_definition(
    &MIN_WRITER_VERSION_PROPERTY,
    "delta.minWriterVersion",
    ("2", 2),
    /* invalid */ Some("x"),
    /* default */ None,
))]
fn all_known_definitions_parse_only_their_own_entry(#[case] check: fn()) {
    check();
}

fn assert_definition<T: Debug + PartialEq + Clone + Send + Sync + 'static>(
    property: &'static TableProperty<T>,
    key: &str,
    valid: (&str, T),
    invalid: Option<&str>,
    default: Option<T>,
) {
    // GIVEN: a definition with independently expected keys and typed defaults.
    assert_eq!(property.key(), key);
    assert_eq!(property.default_value(), default, "{key}");
    if key != "delta.minReaderVersion" && key != "delta.minWriterVersion" {
        assert!(is_known_stored_property(key), "unclassified key: {key}");
    } else {
        assert!(
            !is_known_stored_property(key),
            "protocol key classified as stored: {key}"
        );
    }
    // WHEN: the property is absent from stored configuration.
    let properties = TableProperties::default();

    // THEN: access preserves absence or follows the declared default policy.
    assert!(properties.get(property).unwrap().is_none(), "{key}");
    assert_eq!(
        properties.get_or_default(property).unwrap(),
        default.clone(),
        "{key}",
    );
    if let Some(default) = &default {
        assert_eq!(
            properties.get_effective(property).unwrap(),
            *default,
            "{key}"
        );
    } else {
        let error = properties.get_effective(property).unwrap_err();
        assert!(
            matches!(
                &error,
                Error::Kernel(kernel_error) if matches!(
                    kernel_error.without_backtrace(),
                    KernelError::MissingData(message) if message.contains(key)
                )
            ),
            "{key}: {error}"
        );
    }
    assert_eq!(property.parse(valid.0).unwrap(), valid.1, "{key}");
    let properties: TableProperties = [(key, valid.0)].into_iter().collect();
    assert_eq!(
        properties.get_effective(property).unwrap(),
        valid.1,
        "{key}"
    );
    assert_eq!(properties.get(property).unwrap(), Some(valid.1), "{key}");
    if let Some(invalid) = invalid {
        // WHEN: the stored value is malformed.
        let properties: TableProperties = [(key, invalid)].into_iter().collect();

        // THEN: fallback accessors retain the key, rejected input, and typed parser error.
        for error in [
            properties.get(property).unwrap_err(),
            properties.get_or_default(property).unwrap_err(),
            properties.get_effective(property).unwrap_err(),
        ] {
            let contextual = assert_table_property_error::<Error>(&error);
            assert_eq!(contextual.key, key);
            assert_eq!(contextual.value, invalid);
            assert_eq!(
                contextual.source.to_string(),
                property.parse(invalid).unwrap_err().to_string()
            );
        }
    }
}

#[rstest]
#[case::quoted_parent("`user.info`.name", vec![ColumnName::new(["user.info", "name"])])]
#[case::nested_columns("id,user.age", vec![ColumnName::new(["id"]), ColumnName::new(["user", "age"])])]
fn stats_column_names_preserve_path_segments(#[case] raw: &str, #[case] expected: Vec<ColumnName>) {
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
    let error = assert_table_property_error::<InvalidPropertyValue>(&error);
    assert_eq!(error.key, PARQUET_FORMAT_VERSION_PROPERTY.key());
    assert_eq!(error.value, "3.0.0");
    assert_eq!(HashMap::from(properties.clone()), map);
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
    assert_eq!(
        properties
            .get(&CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY)
            .unwrap(),
        expected
    );
    assert_eq!(
        properties
            .get_or_default(&CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY)
            .unwrap(),
        resolved
    );
}

#[rstest]
#[case::compound("interval 1 day 2 hours", Ok(Duration::from_secs(26 * 60 * 60)))]
#[case::nanoseconds(
    "interval 1000 nanoseconds",
    Err(ParseIntervalError::UnknownUnit("nanoseconds".into())),
)]
#[case::cancelling_nanoseconds(
    "interval 1 microsecond -1000 nanoseconds",
    Err(ParseIntervalError::UnknownUnit("nanoseconds".into())),
)]
#[case::trailing_junk(
    "interval 1 day junk",
    Err(ParseIntervalError::ParseIntError("junk".into())),
)]
fn strict_retention_parser(
    #[case] raw: &str,
    #[case] expected: StdResult<Duration, ParseIntervalError>,
) {
    assert_eq!(
        LOG_RETENTION_DURATION_PROPERTY
            .parse(raw)
            .map_err(|error| assert_error_source::<ParseIntervalError>(&error).clone()),
        expected,
    );
    let properties: TableProperties = [(LOG_RETENTION_DURATION, raw)].into_iter().collect();
    let result = properties
        .get(&LOG_RETENTION_DURATION_PROPERTY)
        .map_err(|error| assert_error_source::<ParseIntervalError>(&error).clone());
    assert_eq!(result, expected.map(Some));
}

#[test]
fn invalid_boolean_is_not_replaced_by_default() {
    let map = HashMap::from([(CHECKPOINT_WRITE_STATS_AS_JSON.into(), "invalid".into())]);
    let err = TableProperties::new(map.clone())
        .get_or_default(&CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY)
        .unwrap_err();
    let err = assert_table_property_error::<InvalidBoolean>(&err);
    assert_eq!(err.key, CHECKPOINT_WRITE_STATS_AS_JSON);
    assert_eq!(err.value, "invalid");
    assert_eq!(
        assert_error_source::<InvalidBoolean>(err).clone(),
        InvalidBoolean
    );
}

#[test]
fn retention_default_applies_only_when_absent() {
    let map = HashMap::new();
    let properties = TableProperties::new(map.clone());
    assert_eq!(
        properties.get(&LOG_RETENTION_DURATION_PROPERTY).unwrap(),
        None
    );
    assert_eq!(
        properties
            .get_or_default(&LOG_RETENTION_DURATION_PROPERTY)
            .unwrap(),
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
#[case::unknown_unit("interval 1 picosecond", None)]
#[case::fractional_seconds("interval 0.0000011 seconds", Some(Duration::from_micros(1)))]
#[case::large_weeks("interval 100000000 weeks", Some(Duration::from_secs(700_000_000 * 86_400)))]
fn retention_properties_use_strict_interval_parser(
    #[case] input: &str,
    #[case] expected: Option<Duration>,
    #[values(
        &DELETED_FILE_RETENTION_DURATION_PROPERTY,
        &LOG_RETENTION_DURATION_PROPERTY,
        &SET_TRANSACTION_RETENTION_DURATION_PROPERTY,
        &CHECKPOINT_RETENTION_DURATION_PROPERTY,
    )]
    property: &'static TableProperty<Duration>,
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
            let error = assert_table_property_error::<ParseIntervalError>(&error);
            assert_eq!(error.key, property.key());
            assert_eq!(error.value, input);
            assert!(matches!(
                assert_error_source::<ParseIntervalError>(error.source.as_ref()).clone(),
                ParseIntervalError::UnknownUnit(_)
            ));
            assert!(properties.validate_known().is_err());
        }
    }
    assert_eq!(HashMap::from(properties.clone()), configuration);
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
    let error = assert_table_property_error::<InvalidPropertyValue>(&error);
    assert_eq!(error.key, PARQUET_COMPRESSION_CODEC_PROPERTY.key());
    assert_eq!(error.value, codec);
    assert!(
        properties
            .get_or_default(&PARQUET_COMPRESSION_CODEC_PROPERTY)
            .is_err()
    );
    assert_eq!(HashMap::from(properties.clone()), configuration);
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
#[case::lowercase_write_serializable("writeserializable", Some(IsolationLevel::WriteSerializable))]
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
            let error = assert_table_property_error::<InvalidPropertyValue>(&error);
            assert_eq!(error.key, ISOLATION_LEVEL_PROPERTY.key());
            assert_eq!(error.value, value);
        }
    }
    assert_eq!(HashMap::from(properties.clone()), configuration);
    assert!(properties.unknown_properties().is_empty());
}
