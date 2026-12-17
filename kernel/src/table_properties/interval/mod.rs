//! Parsing for Delta retention table properties.

use std::time::Duration;

const NANOS_PER_MICROSECOND: i128 = 1_000;
const MICROS_PER_MILLISECOND: i64 = 1_000;
const MICROS_PER_SECOND: i64 = 1_000 * MICROS_PER_MILLISECOND;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
const NANOS_PER_SECOND: i128 = MICROS_PER_SECOND as i128 * NANOS_PER_MICROSECOND;

/// Why a retention interval could not be parsed.
///
/// CREATE and ALTER return this diagnostic through [`crate::KernelError::ParseIntervalError`].
#[derive(thiserror::Error, Debug, PartialEq, Eq)]
pub enum ParseIntervalError {
    /// The input string is not a valid interval
    #[error("'{0}' is not an interval")]
    NotAnInterval(String),
    /// Couldn't parse the input as a number
    #[error("Unable to parse '{0}' as a number")]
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
    /// A retention table property contains a malformed or unsupported interval.
    ///
    /// Property validation wraps a parser-level reason here so callers can match one error kind
    /// and inspect both the property context and its typed cause. The display text also includes
    /// the cause for callers that render only this diagnostic.
    #[error("Invalid value '{value}' for table property '{key}': {source}")]
    InvalidProperty {
        /// The property containing the invalid value.
        key: String,
        /// The interval supplied for the property.
        value: String,
        /// The specific parse failure.
        #[source]
        source: Box<ParseIntervalError>,
    },
}

/// Parses complete number/unit pairs using the [Spark interval parser]'s accumulator bounds.
///
/// `allow_nanos` additionally permits integer nanosecond components. Fractional seconds truncate
/// to microseconds per component. Retention requires zero net months and a nonnegative fixed
/// duration.
///
/// [Spark interval parser]: https://github.com/apache/spark/blob/5a57efdcee9e6569d8de4272bda258788cf349e3/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkIntervalUtils.scala#L134
pub(super) fn parse_interval(
    value: &str,
    allow_nanos: bool,
) -> Result<Duration, ParseIntervalError> {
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

    // Keep Spark's separate month/day accumulators and retain nanos in the time accumulator.
    let mut months = 0_i32;
    let mut days = 0_i32;
    let mut time_nanos = 0_i128;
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
            "nanosecond" if allow_nanos => {
                time_nanos = checked_add_time_nanos(time_nanos, i128::from(whole))
                    .ok_or_else(unsupported_interval)?;
            }
            _ => {
                let scale = fixed_unit_micros(unit)
                    .ok_or_else(|| ParseIntervalError::UnknownUnit(raw_unit.to_owned()))?;
                let component = whole.checked_mul(scale).ok_or_else(unsupported_interval)?;
                time_nanos = checked_add_time_nanos(
                    time_nanos,
                    i128::from(component) * NANOS_PER_MICROSECOND,
                )
                .and_then(|total| {
                    checked_add_time_nanos(
                        total,
                        i128::from(sign * fraction.unwrap_or(0)) * NANOS_PER_MICROSECOND,
                    )
                })
                .ok_or_else(unsupported_interval)?;
            }
        }
    }

    if months != 0 {
        return Err(unsupported_interval());
    }
    let day_nanos = i128::from(days) * i128::from(MICROS_PER_DAY) * NANOS_PER_MICROSECOND;
    // Spark bounds days separately from time; combining them must not reapply the time bound.
    let fixed_nanos = day_nanos
        .checked_add(time_nanos)
        .ok_or_else(unsupported_interval)?;
    if fixed_nanos < 0 {
        return Err(ParseIntervalError::NegativeInterval(value.to_owned()));
    }
    duration_from_nanos(fixed_nanos).ok_or_else(unsupported_interval)
}

/// Reads complete intervals or the first component when the remaining tokens cannot be parsed.
pub(super) fn parse_interval_for_read(value: &str) -> Option<Duration> {
    parse_interval(value, true).ok().or_else(|| {
        let mut components = value.split_whitespace();
        let prefix = [components.next()?, components.next()?, components.next()?].join(" ");
        parse_interval(&prefix, true).ok()
    })
}

/// Retains a nanosecond remainder within Spark's signed-microsecond time accumulator range.
fn checked_add_time_nanos(total: i128, component: i128) -> Option<i128> {
    let total = total.checked_add(component)?;
    i64::try_from(total.div_euclid(NANOS_PER_MICROSECOND)).ok()?;
    Some(total)
}

fn fixed_unit_micros(unit: &str) -> Option<i64> {
    Some(match unit {
        "microsecond" => 1,
        "millisecond" => MICROS_PER_MILLISECOND,
        "second" => MICROS_PER_SECOND,
        "minute" => MICROS_PER_MINUTE,
        "hour" => MICROS_PER_HOUR,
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
        // Spark truncates each fraction, so 0.123456789 seconds contributes 123456 microseconds.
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
mod tests;
