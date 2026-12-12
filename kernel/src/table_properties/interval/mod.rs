//! Parsing for Delta retention table properties.

use std::time::Duration;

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
/// Snapshot construction returns this diagnostic through
/// [`crate::KernelError::ParseIntervalError`].
/// CREATE and ALTER include the parse reason in their table property validation errors.
#[derive(thiserror::Error, Debug)]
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
    /// A stored table property contains a malformed or unsupported retention interval.
    #[error("Invalid value '{value}' for table property '{key}': {source}")]
    InvalidProperty {
        /// The property containing the invalid value.
        key: String,
        /// The interval as stored in the table metadata.
        value: String,
        /// The specific parse failure.
        #[source]
        source: Box<ParseIntervalError>,
    },
}

/// Reads stored intervals, including complete single-component values accepted by Kernel's
/// original parser. See [`super::TableProperties`] for the supported syntax.
pub(super) fn parse_stored_interval(value: &str) -> Result<Duration, ParseIntervalError> {
    parse_interval(value).or_else(|error| parse_single_component_interval(value).ok_or(error))
}

fn parse_single_component_interval(value: &str) -> Option<Duration> {
    let mut tokens = value.split_whitespace();
    let (Some("interval"), Some(number), Some(unit), None) =
        (tokens.next(), tokens.next(), tokens.next(), tokens.next())
    else {
        return None;
    };
    let number: i64 = number.parse().ok()?;
    let number = u64::try_from(number).ok()?;
    let unit = unit.strip_suffix('s').unwrap_or(unit);
    let nanos_per_unit = if unit == "nanosecond" {
        1
    } else {
        i128::from(fixed_unit_micros(unit)?) * NANOS_PER_MICROSECOND
    };
    duration_from_nanos(i128::from(number) * nanos_per_unit)
}

/// Parses a complete interval for CREATE and ALTER using the [Spark interval parser]'s accumulator
/// bounds. Retention requires zero net months and a nonnegative fixed duration in signed 64-bit
/// microseconds.
///
/// [Spark interval parser]: https://github.com/apache/spark/blob/5a57efdcee9e6569d8de4272bda258788cf349e3/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkIntervalUtils.scala#L134
pub(super) fn parse_interval(value: &str) -> Result<Duration, ParseIntervalError> {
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
