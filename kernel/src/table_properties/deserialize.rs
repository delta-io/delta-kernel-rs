//! For now we just use simple functions to deserialize table properties from strings. This allows
//! us to relatively simply implement the functionality described in the protocol and expose
//! 'simple' types to the user in the [`TableProperties`] struct. E.g. we can expose a `bool`
//! directly instead of a `BoolConfig` type that we implement `Deserialize` for.
use std::num::NonZero;
use std::str::SplitWhitespace;
use std::time::Duration;

use tracing::warn;

use super::*;
use crate::expressions::ColumnName;
use crate::table_features::ColumnMappingMode;

const NANOS_PER_MICROSECOND: i128 = 1_000;
const MICROS_PER_MILLISECOND: i64 = 1_000;
const MICROS_PER_SECOND: i64 = 1_000 * MICROS_PER_MILLISECOND;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
const MICROS_PER_WEEK: i64 = 7 * MICROS_PER_DAY;
const NANOS_PER_SECOND: i128 = MICROS_PER_SECOND as i128 * NANOS_PER_MICROSECOND;

/// Why a retention interval could not be parsed.
///
/// CREATE and ALTER include this diagnostic in the table property validation error.
#[derive(thiserror::Error, Debug)]
pub enum ParseIntervalError {
    /// The input string is not a valid interval
    #[error("'{0}' is not an interval")]
    NotAnInterval(String),
    /// Couldn't parse the input string as an integer
    #[error("Unable to parse '{0}' as an integer")]
    ParseIntError(String),
    /// The total duration is negative
    #[error("Interval '{0}' cannot be negative")]
    NegativeInterval(String),
    /// The interval uses unsupported units or fractions, or exceeds the supported duration range
    #[error("Unsupported interval '{0}'")]
    UnsupportedInterval(String),
    /// Unknown unit
    #[error("Unknown interval unit '{0}'")]
    UnknownUnit(String),
}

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
pub(crate) fn parse_interval(value: &str) -> Result<Duration, ParseIntervalError> {
    parse_interval_duration(value).or_else(|error| {
        // Preserve complete intervals that match the legacy single-component syntax.
        parse_legacy_interval(value)
            .and_then(|(duration, mut rest)| rest.next().is_none().then_some(duration))
            .ok_or(error)
    })
}

fn parse_stored_interval(value: &str) -> Option<Duration> {
    // Honor a legacy first component if full parsing fails so that the default retention
    // cannot shorten the retention period of an existing table in this case.
    parse_interval_duration(value)
        .ok()
        .or_else(|| parse_legacy_interval(value).map(|(duration, _rest)| duration))
}

fn parse_legacy_interval(value: &str) -> Option<(Duration, SplitWhitespace<'_>)> {
    let mut tokens = value.split_whitespace();
    if tokens.next()? != "interval" {
        return None;
    }
    let number: i64 = tokens.next()?.parse().ok()?;
    let number = u64::try_from(number).ok()?;
    let unit = tokens.next()?;
    let unit = unit.strip_suffix('s').unwrap_or(unit);
    let nanos_per_unit = if unit == "nanosecond" {
        1
    } else {
        i128::from(fixed_unit_micros(unit)?) * NANOS_PER_MICROSECOND
    };
    let duration = duration_from_nanos(i128::from(number) * nanos_per_unit)?;
    Some((duration, tokens))
}

/// Parses Delta Spark retention intervals using the [Spark interval parser]'s accumulator bounds.
/// Retention requires zero net months and a nonnegative fixed duration in signed 64-bit
/// microseconds.
///
/// [Spark interval parser]: https://github.com/apache/spark/blob/5a57efdcee9e6569d8de4272bda258788cf349e3/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkIntervalUtils.scala#L134
fn parse_interval_duration(value: &str) -> Result<Duration, ParseIntervalError> {
    let not_an_interval = || ParseIntervalError::NotAnInterval(value.to_owned());
    let unsupported_interval = || ParseIntervalError::UnsupportedInterval(value.to_owned());
    // Delta uses Java's trim and recognizes the prefix only with a literal space. When it adds
    // a prefix to the value, any leading DEL byte becomes interior to Spark's input.
    let trimmed = value.trim_matches(|c| c <= ' ');
    let prefix = "interval ";
    let body = if trimmed
        .get(..prefix.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
    {
        &trimmed[prefix.len()..]
    } else {
        trimmed
    };
    let mut tokens = body
        .trim_end_matches(|c: char| c == ' ' || c.is_ascii_control())
        .split(|c| matches!(c, ' ' | '\t'..='\r' | '\x1c'..='\x1f'))
        .filter(|token| !token.is_empty())
        .peekable();
    tokens.peek().ok_or_else(not_an_interval)?;

    // Keep Spark's separate accumulators and bounds until the full duration is known.
    let mut months = 0_i32;
    let mut days = 0_i32;
    let mut micros = 0_i64;
    while let Some(number) = tokens.next() {
        let (sign, digits) = match number.as_bytes()[0] {
            b'+' => (Some(1), &number[1..]),
            b'-' => (Some(-1), &number[1..]),
            _ => (None, number),
        };
        let digits = if digits.is_empty() {
            tokens.next().ok_or_else(not_an_interval)?
        } else {
            digits
        };
        let (whole, fraction) = parse_interval_number(digits, sign.is_some())
            .ok_or_else(|| ParseIntervalError::ParseIntError(digits.to_owned()))?;
        let sign = sign.unwrap_or(1);
        let whole = sign * whole;
        let raw_unit = tokens.next().ok_or_else(not_an_interval)?;
        let unit = raw_unit.to_lowercase();
        let unit = unit.strip_suffix('s').unwrap_or(&unit);
        if fraction.is_some() && unit != "second" {
            return Err(unsupported_interval());
        }

        match unit {
            "month" => {
                let component = i32::try_from(whole).map_err(|_| unsupported_interval())?;
                months = months
                    .checked_add(component)
                    .ok_or_else(unsupported_interval)?;
            }
            "day" => {
                let component = i32::try_from(whole).map_err(|_| unsupported_interval())?;
                days = days
                    .checked_add(component)
                    .ok_or_else(unsupported_interval)?;
            }
            "year" => {
                // Spark narrows the running month total after adding the scaled year value.
                months = i32::try_from(i128::from(months) + i128::from(whole) * 12)
                    .map_err(|_| unsupported_interval())?;
            }
            "week" => {
                days = i32::try_from(i128::from(days) + i128::from(whole) * 7)
                    .map_err(|_| unsupported_interval())?;
            }
            _ => {
                let scale = fixed_unit_micros(unit)
                    .ok_or_else(|| ParseIntervalError::UnknownUnit(raw_unit.to_owned()))?;
                let component = whole.checked_mul(scale).ok_or_else(unsupported_interval)?;
                micros = micros
                    .checked_add(component)
                    .and_then(|total| total.checked_add(sign * fraction.unwrap_or(0)))
                    .ok_or_else(unsupported_interval)?;
            }
        }
    }

    if months != 0 {
        return Err(unsupported_interval());
    }
    // Delta Spark combines the day and microsecond totals in a signed Long.
    let fixed_micros = i128::from(days) * i128::from(MICROS_PER_DAY) + i128::from(micros);
    let fixed_micros = i64::try_from(fixed_micros).map_err(|_| unsupported_interval())?;
    let fixed_micros = u64::try_from(fixed_micros)
        .map_err(|_| ParseIntervalError::NegativeInterval(value.to_owned()))?;
    Ok(Duration::from_micros(fixed_micros))
}

fn fixed_unit_micros(unit: &str) -> Option<i64> {
    Some(match unit {
        "microsecond" => 1,
        "millisecond" => MICROS_PER_MILLISECOND,
        "second" => MICROS_PER_SECOND,
        "minute" => MICROS_PER_MINUTE,
        "hour" => MICROS_PER_HOUR,
        "day" => MICROS_PER_DAY,
        "week" => MICROS_PER_WEEK,
        _ => return None,
    })
}

fn duration_from_nanos(nanos: i128) -> Option<Duration> {
    let seconds = u64::try_from(nanos / NANOS_PER_SECOND).ok()?;
    let subsec_nanos = u32::try_from(nanos % NANOS_PER_SECOND).ok()?;
    Some(Duration::new(seconds, subsec_nanos))
}

/// Returns the unsigned integer value and optional fractional seconds in microseconds.
fn parse_interval_number(digits: &str, has_sign: bool) -> Option<(i64, Option<i64>)> {
    let (whole, fraction) = digits
        .split_once('.')
        .map_or((digits, None), |(whole, fraction)| (whole, Some(fraction)));
    // Spark permits a bare decimal point after an explicit sign, as in `+. seconds`.
    let whole = if whole.is_empty() && fraction.is_some_and(|f| has_sign || !f.is_empty()) {
        0
    } else {
        if !whole.bytes().all(|digit| digit.is_ascii_digit()) {
            return None;
        }
        whole.parse().ok()?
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
            .fold(0, |micros, digit| micros * 10 + i64::from(digit - b'0'));
        Some(micros)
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

    #[test]
    fn test_parse_interval() {
        assert_eq!(
            parse_interval("interval 123 nanosecond").unwrap(),
            Duration::from_nanos(123)
        );

        assert_eq!(
            parse_interval("interval 123 nanoseconds").unwrap(),
            Duration::from_nanos(123)
        );

        assert_eq!(
            parse_interval("interval 123 microsecond").unwrap(),
            Duration::from_micros(123)
        );

        assert_eq!(
            parse_interval("interval 123 microseconds").unwrap(),
            Duration::from_micros(123)
        );

        assert_eq!(
            parse_interval("interval 123 millisecond").unwrap(),
            Duration::from_millis(123)
        );

        assert_eq!(
            parse_interval("interval 123 milliseconds").unwrap(),
            Duration::from_millis(123)
        );

        assert_eq!(
            parse_interval("interval 123 second").unwrap(),
            Duration::from_secs(123)
        );

        assert_eq!(
            parse_interval("interval 123 seconds").unwrap(),
            Duration::from_secs(123)
        );

        assert_eq!(
            parse_interval("interval 123 minute").unwrap(),
            Duration::from_secs(123 * 60)
        );

        assert_eq!(
            parse_interval("interval 123 minutes").unwrap(),
            Duration::from_secs(123 * 60)
        );

        assert_eq!(
            parse_interval("interval 123 hour").unwrap(),
            Duration::from_secs(123 * 3600)
        );

        assert_eq!(
            parse_interval("interval 123 hours").unwrap(),
            Duration::from_secs(123 * 3600)
        );

        assert_eq!(
            parse_interval("interval 123 day").unwrap(),
            Duration::from_secs(123 * 86400)
        );

        assert_eq!(
            parse_interval("interval 123 days").unwrap(),
            Duration::from_secs(123 * 86400)
        );

        assert_eq!(
            parse_interval("interval 123 week").unwrap(),
            Duration::from_secs(123 * 604800)
        );

        assert_eq!(
            parse_interval("interval 123 week").unwrap(),
            Duration::from_secs(123 * 604800)
        );
    }

    #[rstest]
    #[case::week("wEeK", Duration::from_secs(604_800))]
    #[case::day("dAy", Duration::from_secs(86_400))]
    #[case::hour("HouR", Duration::from_secs(3_600))]
    #[case::minute("MiNuTe", Duration::from_secs(60))]
    #[case::second("SeCoNd", Duration::from_secs(1))]
    #[case::millisecond("MilliSecond", Duration::from_millis(1))]
    #[case::microsecond("MicroSecond", Duration::from_micros(1))]
    fn parses_fixed_units(
        #[case] unit: &str,
        #[case] duration: Duration,
        #[values("", "interval ", "  InTeRvAl ")] prefix: &str,
        #[values("", "s")] plural: &str,
        #[values("", "+", "+\t")] sign: &str,
    ) {
        let input = format!("{prefix}{sign}0007 {unit}{plural}");
        assert_eq!(parse_interval(&input).unwrap(), duration * 7, "{input:?}");
    }

    #[rstest]
    #[case::week("week")]
    #[case::day("day")]
    #[case::hour("hour")]
    #[case::minute("minute")]
    #[case::second("second")]
    #[case::millisecond("millisecond")]
    #[case::microsecond("microsecond")]
    fn signed_fixed_units_cancel(#[case] unit: &str, #[values("", "\n")] after_sign: &str) {
        let input = format!("-2 {unit}s +{after_sign}3 {unit}s -{after_sign}1 {unit}");
        assert_eq!(parse_interval(&input).unwrap(), Duration::ZERO, "{input:?}");
    }

    #[rstest]
    #[case::single_component("interval 7 days", Duration::from_secs(7 * 86_400))]
    #[case::reproduces_seven_days_one_hour("interval 7 days 1 hour", Duration::from_secs(169 * 3_600))]
    #[case::week_and_days("4 weeks 2 days", Duration::from_secs(30 * 86_400))]
    #[case::all_fixed_units(
        "1 week 2 days 3 hours 4 minutes 5.123456789 seconds 6 milliseconds 7 microseconds",
        Duration::new(9 * 86_400 + 3 * 3_600 + 4 * 60 + 5, 129_463_000)
    )]
    #[case::repeated_and_out_of_order("2 HOURS 1 day 3 hours", Duration::from_secs(29 * 3_600))]
    #[case::signed_and_mixed_case(" INTERVAL 2 HOURS - 45 Minutes +15 minutes ", Duration::from_secs(90 * 60))]
    #[case::fractional_cancellation("30 minutes -0.5 seconds -1799.5 seconds", Duration::ZERO)]
    #[case::day_cancels_time("-1 day 24 hours", Duration::ZERO)]
    #[case::one_microsecond_left(
        "1 day -23 hours -59 minutes -59.999999999 seconds",
        Duration::from_micros(1)
    )]
    #[case::zero_year_and_month("0 year +0 months", Duration::ZERO)]
    #[case::calendar_cancellation("interval 1 year -12 months 1 day", Duration::from_secs(86_400))]
    #[case::negative_year("-1 YEAR 3 MONTHS 9 Month 1 day", Duration::from_secs(86_400))]
    #[case::unicode_case_fold("1 wee\u{212a}", Duration::from_secs(604_800))]
    fn parses_complete_intervals(#[case] input: &str, #[case] expected: Duration) {
        assert_eq!(parse_interval(input).unwrap(), expected);
    }

    #[rstest]
    fn parses_spark_whitespace(
        #[values(' ', '\t', '\n', '\x0b', '\x0c', '\r', '\x1c', '\x1d', '\x1e', '\x1f')]
        separator: char,
    ) {
        let input = format!(
            "{separator}interval {separator}+{separator}1{separator}day{separator}2{separator}hours{separator}"
        );
        assert_eq!(
            parse_interval(&input).unwrap(),
            Duration::from_secs(26 * 3_600)
        );
    }

    #[rstest]
    #[case::leading_nul("\0interval 1 day")]
    #[case::leading_escape("\x1b1 day")]
    #[case::trailing_del("interval 1 day\x7f")]
    #[case::trailing_controls("1 day\x7f\x01\x7f")]
    fn trims_interval_edge_controls(#[case] input: &str) {
        assert_eq!(parse_interval(input).unwrap(), Duration::from_secs(86_400));
    }

    #[rstest]
    #[case::tab_after_uppercase_prefix("INTERVAL\t7 DAYS")]
    #[case::field_separator_after_prefix("interval\x1c7 days")]
    #[case::leading_del_before_prefix("\x7finterval 7 days")]
    #[case::leading_del_without_prefix("\x7f7 days")]
    #[case::del_after_prefix("interval \x7f7 days")]
    fn rejects_invalid_delta_interval_prefixes(#[case] input: &str) {
        assert!(parse_interval(input).is_err(), "{input:?}");
    }

    #[rstest]
    fn rejects_other_token_separators(
        #[values(
            "\0", "\x1b", "\x7f", "\u{85}", "\u{a0}", "\u{2003}", "\u{2028}", "\u{202f}",
            "\u{3000}"
        )]
        separator: &str,
        #[values(("interval", "1 day"), ("1", "day"), ("1 day", "2 hours"), ("+", "1 day"), ("1.25", "seconds"))]
        tokens: (&str, &str),
    ) {
        let (before, after) = tokens;
        let input = format!("{before}{separator}{after}");
        assert!(parse_interval_duration(&input).is_err(), "{input:?}");
    }

    #[rstest]
    #[case::empty_fraction("1. seconds", 1_000_000)]
    #[case::one_digit("0.1 second", 100_000)]
    #[case::two_digits("0.12 seconds", 120_000)]
    #[case::three_digits("123.001 seconds", 123_001_000)]
    #[case::four_digits("0.1234 seconds", 123_400)]
    #[case::five_digits("0.12345 seconds", 123_450)]
    #[case::six_digits("1.001001 seconds", 1_001_001)]
    #[case::seven_digits("0.1234567 seconds", 123_456)]
    #[case::eight_digits("0.12345678 seconds", 123_456)]
    #[case::nine_digits("0.123456789 seconds", 123_456)]
    #[case::fraction_without_whole(".999999999 seconds", 999_999)]
    #[case::positive_fraction_without_whole("+ .25 seconds", 250_000)]
    #[case::negative_fraction_without_whole("1 second -.5 seconds", 500_000)]
    #[case::positive_bare_point("+. seconds", 0)]
    #[case::negative_bare_point("- . seconds", 0)]
    #[case::negative_submicrosecond("-0.000000999 seconds", 0)]
    #[case::truncates_each_fraction("0.000000999 seconds .000000999 seconds", 0)]
    fn parses_fractional_seconds(#[case] input: &str, #[case] micros: u64) {
        assert_eq!(
            parse_interval(input).unwrap(),
            Duration::from_micros(micros)
        );
    }

    #[rstest]
    fn rejects_fractions_on_other_units(
        #[values(
            "year",
            "month",
            "week",
            "day",
            "hour",
            "minute",
            "millisecond",
            "microsecond",
            "nanosecond"
        )]
        unit: &str,
        #[values("1.", ".1", "0.0", "+.")] fraction: &str,
    ) {
        let input = format!("{fraction} {unit}s");
        assert!(parse_interval(&input).is_err(), "{input:?}");
    }

    #[rstest]
    #[case::empty("")]
    #[case::only_whitespace(" \r\n\t ")]
    #[case::prefix_only("interval")]
    #[case::invalid_prefix("interval1 day")]
    #[case::no_interval("whatever")]
    #[case::repeated_prefix("interval interval 1 day")]
    #[case::missing_number("interval two years")]
    #[case::missing_unit("interval 2")]
    #[case::missing_fractional_unit("1.2")]
    #[case::missing_separator("1day")]
    #[case::missing_separator_after_unit("1 days+2 hours")]
    #[case::unknown_unit("interval 2 fortnight")]
    #[case::abbreviated_unit("2 ms")]
    #[case::extra_unit_suffix("2 hourss")]
    #[case::invalid_unit_character("2 hourX")]
    #[case::non_ascii_unit("1 micro\u{17f}econd")]
    #[case::conjunction("1 day and 2 hours")]
    #[case::comma("1 day, 2 hours")]
    #[case::typed_interval("INTERVAL '1 02:03:04' DAY TO SECOND")]
    #[case::non_decimal_value("0x10 seconds")]
    #[case::scientific_notation("1e3 seconds")]
    #[case::digit_separator("1_000 seconds")]
    #[case::non_ascii_digit("\u{ff11} second")]
    #[case::trailing_garbage("interval 7 days foo")]
    #[case::trailing_number("interval 7 days 2")]
    #[case::trailing_sign("interval 7 days -")]
    #[case::duplicate_sign("interval 7 days - +2 hours")]
    #[case::sign_only("+")]
    #[case::missing_signed_number("- second")]
    #[case::fraction_without_digits(". seconds")]
    #[case::duplicate_decimal_point("1..5 seconds")]
    #[case::nondigit_in_fraction("1.1a1 seconds")]
    #[case::excess_fraction_precision("0.1234567890 seconds")]
    #[case::negative("interval -25 hours")]
    #[case::negative_total("1 day -25 hours")]
    #[case::one_microsecond_negative("1 day -86400.000001 seconds")]
    #[case::nonzero_months("interval 2 months")]
    #[case::nonzero_months_in_compound("1 day 2 months")]
    #[case::nonzero_years("interval 2 years")]
    #[case::negative_net_months("1 year -13 months 1 day")]
    #[case::overflow_number("9223372036854775808 seconds")]
    #[case::overflow_large_component("9223372036854775807 days")]
    fn rejects_invalid_intervals(#[case] input: &str) {
        assert!(parse_interval(input).is_err(), "{input:?}");
    }

    #[test]
    fn reports_invalid_number_after_separate_sign() {
        let error = parse_interval("interval - two weeks").unwrap_err();
        assert!(
            matches!(&error, ParseIntervalError::ParseIntError(digits) if digits == "two"),
            "{error:?}"
        );
    }

    #[rstest]
    #[case::hour("hour", 3_600_000_000)]
    #[case::minute("minute", 60_000_000)]
    #[case::second("second", 1_000_000)]
    #[case::millisecond("millisecond", 1_000)]
    #[case::microsecond("microsecond", 1)]
    fn checks_each_signed_time_component(
        #[case] unit: &str,
        #[case] micros_per_unit: u64,
        #[values(("+", "-"), ("-", "+"))] signs: (&str, &str),
    ) {
        let (first, second) = signs;
        let max = i64::MAX as u64 / micros_per_unit;
        let overflow = max + 1;
        let at_limit = format!("{first}{max} {unit}s {second}{max} {unit}s");
        let over_limit = format!("{first}{overflow} {unit}s {second}{overflow} {unit}s");
        assert_eq!(
            parse_interval(&at_limit).unwrap(),
            Duration::ZERO,
            "{at_limit}"
        );
        assert!(parse_interval(&over_limit).is_err(), "{over_limit}");
    }

    #[rstest]
    #[case::time_maximum("9223372036854.775807999 seconds", Duration::from_micros(i64::MAX as u64))]
    #[case::time_minimum(
        "-9223372036854.775808 seconds 9223372036854775807 microseconds 1 microsecond",
        Duration::ZERO
    )]
    #[case::combined_maximum(
        "1 day 9223371950454775807 microseconds",
        Duration::from_micros(i64::MAX as u64)
    )]
    #[case::time_addition_order("9223372036854775807 microseconds -1 microsecond 1 microsecond", Duration::from_micros(i64::MAX as u64))]
    #[case::day_limits("2147483647 days -2147483648 days 1 day", Duration::ZERO)]
    #[case::month_limits("2147483647 months -2147483648 months 1 month", Duration::ZERO)]
    #[case::scaled_weeks_narrow_after_adding_days(
        "-2147483648 days 306783379 weeks -5 days",
        Duration::ZERO
    )]
    #[case::scaled_years_narrow_after_adding_months(
        "-5 months 178956971 years -2147483647 months",
        Duration::ZERO
    )]
    fn accepts_in_range_field_totals(#[case] input: &str, #[case] expected: Duration) {
        assert_eq!(parse_interval(input).unwrap(), expected);
    }

    #[rstest]
    #[case::day_out_of_range_before_add("-1 day 2147483648 days -2147483647 days")]
    #[case::month_out_of_range_before_add("-1 month 2147483648 months -2147483647 months")]
    #[case::days_overflow("2147483647 days 1 day -2147483647 days -1 day")]
    #[case::days_underflow("-2147483648 days -1 day 2147483647 days 2 days")]
    #[case::months_overflow("2147483647 months 1 month -2147483647 months -1 month")]
    #[case::months_underflow("-2147483648 months -1 month 2147483647 months 2 months")]
    #[case::scaled_weeks_overflow("306783379 weeks -2147483648 days -5 days")]
    #[case::scaled_years_overflow("178956971 years -2147483648 months -4 months")]
    #[case::time_overflow("9223372036854775807 microseconds 1 microsecond -1 microsecond")]
    #[case::time_underflow(
        "-9223372036854775807 microseconds -2 microseconds 9223372036854775807 microseconds 2 microseconds"
    )]
    #[case::combined_overflow("9223372036854775807 microseconds 1 day")]
    #[case::combined_overflow_wraps_positive("213503983 days 1 hour")]
    #[case::fractional_time_overflow("9223372036854.775808 seconds")]
    #[case::fractional_time_underflow(
        "-9223372036854.775809 seconds 9223372036854775807 microseconds 2 microseconds"
    )]
    fn rejects_out_of_range_field_totals(#[case] input: &str) {
        assert!(parse_interval(input).is_err(), "{input:?}");
    }

    #[rstest]
    #[case::legacy_tab_after_prefix("interval\t7 days", Duration::from_secs(7 * 86_400))]
    #[case::legacy_wide_seconds("interval 9223372036854775807 seconds", Duration::from_secs(i64::MAX as u64))]
    #[case::legacy_wide_minutes(
        "interval 307445734561825860 minutes",
        Duration::from_secs(18_446_744_073_709_551_600)
    )]
    #[case::legacy_unicode_separator("interval 1\u{a0}day", Duration::from_secs(86_400))]
    fn preserves_kernel_interval_forms(#[case] input: &str, #[case] expected: Duration) {
        assert_eq!(parse_interval(input).unwrap(), expected);
    }

    #[rstest]
    #[case::compound_nanoseconds("interval 1 microsecond 123 nanoseconds")]
    #[case::signed_nanoseconds("1 microsecond -999 nanoseconds")]
    #[case::prefixless_nanoseconds("5 nanoseconds")]
    #[case::uppercase_nanoseconds("INTERVAL 5 NANOSECONDS")]
    #[case::legacy_duration_overflow("interval 307445734561825861 minutes")]
    #[case::wide_seconds_with_tail("interval 9223372036854775807 seconds 0 seconds")]
    #[case::legacy_separator_with_tail("interval 1\u{a0}day 1 hour")]
    fn rejects_invalid_kernel_interval_forms(#[case] input: &str) {
        assert!(parse_interval(input).is_err(), "{input:?}");
    }

    #[rstest]
    #[case::legacy_prefix("interval 40 days foo", Some(Duration::from_secs(40 * 86_400)))]
    #[case::legacy_wide_prefix("interval 9223372036854775807 seconds foo", Some(Duration::from_secs(i64::MAX as u64)))]
    #[case::legacy_prefix_with_month_tail("interval 7 days 1 month", Some(Duration::from_secs(7 * 86_400)))]
    #[case::legacy_nanoseconds_with_tail(
        "interval 123 nanoseconds 1 microsecond",
        Some(Duration::from_nanos(123))
    )]
    #[case::complete_duration("interval 40 days 1 hour", Some(Duration::from_secs(40 * 86_400 + 3_600)))]
    #[case::signed_duration("interval 8 days -1 hour", Some(Duration::from_secs(8 * 86_400 - 3_600)))]
    #[case::prefixless_duration("2 weeks", Some(Duration::from_secs(14 * 86_400)))]
    #[case::invalid_prefix("interval two weeks", None)]
    #[case::uppercase_prefix_with_invalid_tail("INTERVAL 7 days foo", None)]
    #[case::negative_prefix_with_invalid_tail("interval -1 days foo", None)]
    #[case::no_legacy_prefix("40 days foo", None)]
    #[case::legacy_overflow("interval 9223372036854775807 days", None)]
    fn parses_stored_retention_properties(#[case] input: &str, #[case] expected: Option<Duration>) {
        let keys = [
            DELETED_FILE_RETENTION_DURATION,
            LOG_RETENTION_DURATION,
            SET_TRANSACTION_RETENTION_DURATION,
        ];
        let properties = TableProperties::from(keys.map(|key| (key, input)));
        assert_eq!(properties.deleted_file_retention_duration, expected);
        assert_eq!(properties.log_retention_duration, expected);
        assert_eq!(properties.set_transaction_retention_duration, expected);
        for key in keys {
            assert_eq!(
                properties.unknown_properties.get(key).map(String::as_str),
                expected.is_none().then_some(input)
            );
        }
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
