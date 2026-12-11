//! For now we just use simple functions to deserialize table properties from strings. This allows
//! us to relatively simply implement the functionality described in the protocol and expose
//! 'simple' types to the user in the [`TableProperties`] struct. E.g. we can expose a `bool`
//! directly instead of a `BoolConfig` type that we implement `Deserialize` for.
use std::borrow::Cow;
use std::num::NonZero;
use std::time::Duration;

use tracing::warn;

use super::*;
use crate::expressions::ColumnName;
use crate::table_features::ColumnMappingMode;
use crate::utils::require;

const NANOS_PER_MICROSECOND: i128 = 1_000;
const NANOS_PER_MILLISECOND: i128 = 1_000 * NANOS_PER_MICROSECOND;
const NANOS_PER_SECOND: i128 = 1_000 * NANOS_PER_MILLISECOND;
const NANOS_PER_MINUTE: i128 = 60 * NANOS_PER_SECOND;
const NANOS_PER_HOUR: i128 = 60 * NANOS_PER_MINUTE;
const NANOS_PER_DAY: i128 = 24 * NANOS_PER_HOUR;
const NANOS_PER_WEEK: i128 = 7 * NANOS_PER_DAY;

impl<K, V, I> From<I> for TableProperties
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str> + Into<String>,
    V: AsRef<str> + Into<String>,
{
    fn from(unparsed: I) -> Self {
        let mut props = TableProperties::default();
        let unparsed = unparsed.into_iter().filter(|(k, v)| {
            // Only keep elements that fail to parse
            try_parse(&mut props, k.as_ref(), v.as_ref()).is_none()
        });
        props.unknown_properties = unparsed.map(|(k, v)| (k.into(), v.into())).collect();
        // The configuration has no defined order, so sort to make equal configurations parse equal.
        props
            .check_constraints
            .sort_by(|a, b| (&a.name, &a.raw_sql).cmp(&(&b.name, &b.raw_sql)));
        props
    }
}

// attempt to parse a key-value pair into a `TableProperties` struct. Returns Some(()) if the key
// was successfully parsed, and None otherwise.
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
        DELETED_FILE_RETENTION_DURATION => {
            props.deleted_file_retention_duration = Some(parse_stored_interval(v)?)
        }
        ENABLE_CHANGE_DATA_FEED => props.enable_change_data_feed = Some(parse_bool(v)?),
        ENABLE_DELETION_VECTORS => props.enable_deletion_vectors = Some(parse_bool(v)?),
        ENABLE_TYPE_WIDENING => props.enable_type_widening = Some(parse_bool(v)?),
        ENABLE_ICEBERG_COMPAT_V1 => props.enable_iceberg_compat_v1 = Some(parse_bool(v)?),
        ENABLE_ICEBERG_COMPAT_V2 => props.enable_iceberg_compat_v2 = Some(parse_bool(v)?),
        ENABLE_ICEBERG_COMPAT_V3 => props.enable_iceberg_compat_v3 = Some(parse_bool(v)?),
        ENABLE_ICEBERG_NATIVE_V4 => props.enable_iceberg_native_v4 = Some(parse_bool(v)?),
        ISOLATION_LEVEL => props.isolation_level = IsolationLevel::try_from(v).ok(),
        LOG_RETENTION_DURATION => props.log_retention_duration = Some(parse_stored_interval(v)?),
        ENABLE_EXPIRED_LOG_CLEANUP => props.enable_expired_log_cleanup = Some(parse_bool(v)?),
        RANDOMIZE_FILE_PREFIXES => props.randomize_file_prefixes = Some(parse_bool(v)?),
        RANDOM_PREFIX_LENGTH => props.random_prefix_length = Some(parse_positive_int(v)?),
        SET_TRANSACTION_RETENTION_DURATION => {
            props.set_transaction_retention_duration = Some(parse_stored_interval(v)?)
        }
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

/// Parses a complete retention duration for table property validation.
pub(crate) fn parse_interval(s: &str) -> Option<Duration> {
    parse_interval_duration(s).ok()
}

fn parse_stored_interval(value: &str) -> Option<Duration> {
    parse_interval(value).or_else(|| {
        // Older readers accepted the first pair of a malformed interval. Preserve that duration
        // on read because falling back to a default could shorten an existing retention period.
        let mut tokens = value.split_whitespace();
        if tokens.next()? != "interval" {
            return None;
        }
        let number: i64 = tokens.next()?.parse().ok()?;
        let number = u64::try_from(number).ok()?;
        let unit = tokens.next()?;
        let nanos = i128::from(number) * fixed_unit_nanos(unit.strip_suffix('s').unwrap_or(unit))?;
        duration_from_nanos(nanos)
    })
}

#[derive(thiserror::Error, Debug)]
pub enum ParseIntervalError {
    /// The input string is not a valid interval
    #[error("'{0}' is not an interval")]
    NotAnInterval(String),
    /// Couldn't parse the input string as an integer
    #[error("Unable to parse '{0}' as an integer")]
    ParseIntError(String),
    /// Negative intervals aren't supported
    #[error("Interval '{0}' cannot be negative")]
    NegativeInterval(String),
    /// Unsupported interval
    #[error("Unsupported interval '{0}'")]
    UnsupportedInterval(String),
    /// Unknown unit
    #[error("Unknown interval unit '{0}'")]
    UnknownUnit(String),
}

/// Accepts case-insensitive number/unit pairs with an optional `interval` prefix. As in
/// Delta Spark, the total fixed duration must be nonnegative and the total calendar months
/// must be zero. See the [Spark interval parser].
///
/// [Spark interval parser]: https://github.com/apache/spark/blob/5a57efdcee9e6569d8de4272bda258788cf349e3/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkIntervalUtils.scala#L134
fn parse_interval_duration(value: &str) -> Result<Duration, ParseIntervalError> {
    let invalid = || ParseIntervalError::NotAnInterval(value.to_string());
    let unsupported = || ParseIntervalError::UnsupportedInterval(value.to_string());
    let mut tokens = value.split_whitespace().peekable();
    if tokens
        .peek()
        .is_some_and(|token| token.eq_ignore_ascii_case("interval"))
    {
        tokens.next();
    }
    require!(tokens.peek().is_some(), invalid());

    // Accumulate signed components before converting to Duration so that they can cancel.
    let mut months = 0_i32;
    let mut nanos = 0_i128;
    while let Some(number) = tokens.next() {
        let (sign, digits) = match number.as_bytes()[0] {
            b'+' => (1, &number[1..]),
            b'-' => (-1, &number[1..]),
            _ => (1, number),
        };
        let digits = if digits.is_empty() {
            tokens.next().ok_or_else(invalid)?
        } else {
            digits
        };
        let (whole, fraction) = parse_interval_number(digits)
            .ok_or_else(|| ParseIntervalError::ParseIntError(number.into()))?;
        let raw_unit = tokens.next().ok_or_else(invalid)?;
        let unit = if raw_unit.bytes().any(|byte| byte.is_ascii_uppercase()) {
            Cow::Owned(raw_unit.to_ascii_lowercase())
        } else {
            Cow::Borrowed(raw_unit)
        };
        let unit = unit.strip_suffix('s').unwrap_or(&unit);
        require!(fraction.is_none() || unit == "second", unsupported());

        match unit {
            "month" => {
                let component = i32::try_from(sign * whole).map_err(|_| unsupported())?;
                months = months.checked_add(component).ok_or_else(unsupported)?;
            }
            "year" => {
                months = i32::try_from(i128::from(months) + sign * whole * 12)
                    .map_err(|_| unsupported())?;
            }
            _ => {
                let nanos_per_unit = fixed_unit_nanos(unit)
                    .ok_or_else(|| ParseIntervalError::UnknownUnit(raw_unit.into()))?;
                // An i64 magnitude scaled by at most a week fits in i128.
                let component = sign * (whole * nanos_per_unit + fraction.unwrap_or(0));
                nanos = nanos.checked_add(component).ok_or_else(unsupported)?;
            }
        }
    }

    require!(months == 0, unsupported());
    require!(
        nanos >= 0,
        ParseIntervalError::NegativeInterval(value.into())
    );
    duration_from_nanos(nanos).ok_or_else(unsupported)
}

fn fixed_unit_nanos(unit: &str) -> Option<i128> {
    Some(match unit {
        "nanosecond" => 1,
        "microsecond" => NANOS_PER_MICROSECOND,
        "millisecond" => NANOS_PER_MILLISECOND,
        "second" => NANOS_PER_SECOND,
        "minute" => NANOS_PER_MINUTE,
        "hour" => NANOS_PER_HOUR,
        "day" => NANOS_PER_DAY,
        "week" => NANOS_PER_WEEK,
        _ => return None,
    })
}

fn duration_from_nanos(nanos: i128) -> Option<Duration> {
    let seconds = u64::try_from(nanos / NANOS_PER_SECOND).ok()?;
    let subsec_nanos = u32::try_from(nanos % NANOS_PER_SECOND).ok()?;
    Some(Duration::new(seconds, subsec_nanos))
}

/// Returns the unsigned integer value and optional fractional seconds in nanoseconds.
fn parse_interval_number(digits: &str) -> Option<(i128, Option<i128>)> {
    let (whole, fraction) = digits
        .split_once('.')
        .map_or((digits, None), |(whole, fraction)| (whole, Some(fraction)));
    let whole = if whole.is_empty() && fraction.is_some_and(|fraction| !fraction.is_empty()) {
        0
    } else {
        if !whole.bytes().all(|digit| digit.is_ascii_digit()) {
            return None;
        }
        i128::from(whole.parse::<i64>().ok()?)
    };
    let fraction = if let Some(fraction) = fraction {
        if fraction.len() > 9 || !fraction.bytes().all(|digit| digit.is_ascii_digit()) {
            return None;
        }
        // Spark accepts up to nine decimal places but truncates to microseconds.
        let micros = fraction
            .bytes()
            .chain(std::iter::repeat(b'0'))
            .take(6)
            .fold(0, |micros, digit| micros * 10 + i128::from(digit - b'0'));
        Some(micros * NANOS_PER_MICROSECOND)
    } else {
        None
    };

    Some((whole, fraction))
}

#[cfg(test)]
mod tests {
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
    #[case::nanos("nanosecond", Duration::from_nanos(123))]
    #[case::micros("microsecond", Duration::from_micros(123))]
    #[case::millis("millisecond", Duration::from_millis(123))]
    #[case::seconds("second", Duration::from_secs(123))]
    #[case::minutes("minute", Duration::from_secs(123 * 60))]
    #[case::hours("hour", Duration::from_secs(123 * 3_600))]
    #[case::days("day", Duration::from_secs(123 * 86_400))]
    #[case::weeks("week", Duration::from_secs(123 * 604_800))]
    fn parse_interval_single_component(
        #[case] unit: &str,
        #[case] duration: Duration,
        #[values("", "s")] suffix: &str,
    ) {
        assert_eq!(
            parse_interval(&format!("interval 123 {unit}{suffix}")),
            Some(duration)
        );
    }

    #[rstest]
    #[case::compound("interval 7 days 1 hour", Duration::from_secs(169 * 3_600))]
    #[case::all_fixed_units(
        "1 week 2 days 3 hours 4 minutes 5.123456789 seconds 6 milliseconds 7 microseconds",
        Duration::new(9 * 86_400 + 3 * 3_600 + 4 * 60 + 5, 129_463_000)
    )]
    #[case::repeated_and_out_of_order("2 HOURS 1 day 3 hours", Duration::from_secs(29 * 3_600))]
    #[case::signed_and_mixed_case(
        " INTERVAL\t2 HOURS - 45 Minutes +15 minutes ",
        Duration::from_secs(90 * 60)
    )]
    #[case::zero("30 minutes -0.5 seconds -1799.5 seconds", Duration::ZERO)]
    #[case::fraction_without_whole(".999999999 seconds", Duration::from_micros(999_999))]
    #[case::empty_fraction("1. seconds", Duration::from_secs(1))]
    #[case::truncates_each_fraction("0.000000999 seconds .000000999 seconds", Duration::ZERO)]
    #[case::nanoseconds("1 microsecond 123 nanoseconds", Duration::from_nanos(1_123))]
    #[case::zero_calendar_months("0 months", Duration::ZERO)]
    #[case::calendar_cancellation("interval 1 year -12 months 1 day", Duration::from_secs(86_400))]
    #[case::max_duration(
        "9223372036854775807 seconds 9223372036854775807 seconds 1 second 999999999 nanoseconds",
        Duration::MAX
    )]
    fn parse_interval_accepts_valid_durations(#[case] input: &str, #[case] expected: Duration) {
        assert_eq!(parse_interval(input), Some(expected));
    }

    #[rstest]
    #[case::empty("")]
    #[case::prefix_only("interval")]
    #[case::invalid_prefix("interval1 day")]
    #[case::missing_number("interval two weeks")]
    #[case::missing_unit("interval 2")]
    #[case::unknown_unit("interval 2 fortnight")]
    #[case::trailing_garbage("interval 7 days foo")]
    #[case::trailing_number("interval 7 days 2")]
    #[case::trailing_sign("interval 7 days -")]
    #[case::duplicate_sign("interval 7 days - +2 hours")]
    #[case::negative("interval -25 hours")]
    #[case::negative_total("1 day -25 hours")]
    #[case::nonzero_months("1 day 2 months")]
    #[case::nonzero_years("interval 2 years")]
    #[case::calendar_overflow("2147483647 months 1 month -2147483647 months -1 month")]
    #[case::calendar_component_overflow("-1 month 2147483648 months -2147483647 months")]
    #[case::fraction_without_digits(". seconds")]
    #[case::signed_fraction_without_digits("+. seconds")]
    #[case::fraction_on_wrong_unit("1.5 days")]
    #[case::excess_fraction_precision("0.1234567890 seconds")]
    #[case::overflow_number("9223372036854775808 seconds")]
    #[case::overflow_large_component("9223372036854775807 days")]
    #[case::overflow_sum("9223372036854775807 seconds 9223372036854775807 seconds 2 seconds")]
    fn parse_interval_rejects_invalid_durations(#[case] input: &str) {
        assert_eq!(parse_interval(input), None);
    }

    #[rstest]
    #[case::legacy_prefix("interval 40 days foo", Some(Duration::from_secs(40 * 86_400)))]
    #[case::no_legacy_prefix("interval two weeks", None)]
    fn malformed_stored_interval_preserves_previous_retention(
        #[case] input: &str,
        #[case] expected: Option<Duration>,
    ) {
        let properties = TableProperties::from([(DELETED_FILE_RETENTION_DURATION, input)]);
        assert_eq!(properties.deleted_file_retention_duration, expected);
        assert_eq!(
            properties
                .unknown_properties
                .get(DELETED_FILE_RETENTION_DURATION)
                .map(String::as_str),
            expected.is_none().then_some(input)
        );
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
            let props = TableProperties::from([(PARQUET_COMPRESSION_CODEC, input)]);
            assert_eq!(props.parquet_compression_codec, Some(expected), "{input}");
            assert!(props.unknown_properties.is_empty(), "{input}");
        }
    }

    #[rstest]
    fn test_parse_compression_codec_unknown_falls_through_to_unknown_properties(
        #[values("brotli", "BROTLI", "lzo", "LZO", "foobar")] codec: &str,
    ) {
        let props = TableProperties::from([(PARQUET_COMPRESSION_CODEC, codec)]);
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
        let props = TableProperties::from([(PARQUET_COMPRESSION_CODEC, "snappy")]);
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
        let props = TableProperties::from([(ISOLATION_LEVEL, value)]);
        assert_eq!(props.isolation_level, expected);
    }
}
