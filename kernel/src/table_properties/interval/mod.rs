//! Parsing for Delta retention table properties.

use std::time::Duration;

use crate::utils::require;

const SECONDS_PER_MINUTE: u64 = 60;
const SECONDS_PER_HOUR: u64 = 60 * SECONDS_PER_MINUTE;
const SECONDS_PER_DAY: u64 = 24 * SECONDS_PER_HOUR;
const SECONDS_PER_WEEK: u64 = 7 * SECONDS_PER_DAY;

/// Parses snapshot interval properties, ignoring tokens after the first number/unit pair.
/// Use [`parse_interval_strict`] for validation, including comparisons with stored values.
pub(crate) fn parse_interval(s: &str) -> Option<Duration> {
    parse_interval_prefix(s)
        .ok()
        .map(|(duration, _rest)| duration)
}

/// Like [`parse_interval`], but rejects trailing tokens such as the `1 hour` in
/// `interval 7 days 1 hour`. Spark sums compound intervals, so ignoring the tail would store a
/// value that Spark and kernel interpret differently.
pub(crate) fn parse_interval_strict(s: &str) -> Option<Duration> {
    let (duration, mut rest) = parse_interval_prefix(s).ok()?;
    rest.next().is_none().then_some(duration)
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

/// This is effectively a simpler version of spark's `CalendarInterval` parser. See spark's
/// `stringToInterval`:
/// https://github.com/apache/spark/blob/5a57efdcee9e6569d8de4272bda258788cf349e3/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkIntervalUtils.scala#L134
///
/// Notably we don't support months nor years, nor do we support fractional values, and negative
/// intervals aren't supported.
///
/// For now this is adapted from delta-rs' `parse_interval` function:
/// https://github.com/delta-io/delta-rs/blob/d4f18b3ae9d616e771b5d0e0fa498d0086fd91eb/crates/core/src/table/config.rs#L474
///
/// See issue delta-kernel-rs/#507 for details: https://github.com/delta-io/delta-kernel-rs/issues/507
fn parse_interval_prefix(
    value: &str,
) -> Result<(Duration, std::str::SplitWhitespace<'_>), ParseIntervalError> {
    let mut it = value.split_whitespace();
    if it.next() != Some("interval") {
        return Err(ParseIntervalError::NotAnInterval(value.to_string()));
    }
    let number = it
        .next()
        .ok_or_else(|| ParseIntervalError::NotAnInterval(value.to_string()))?;
    let number: i64 = number
        .parse()
        .map_err(|_| ParseIntervalError::ParseIntError(number.into()))?;

    // TODO(zach): spark allows negative intervals, but we don't
    require!(
        number >= 0,
        ParseIntervalError::NegativeInterval(value.to_string())
    );

    // convert to u64 since Duration expects it
    let number = number as u64; // non-negative i64 => always safe

    let unit = it
        .next()
        .ok_or_else(|| ParseIntervalError::NotAnInterval(value.to_string()))?;
    let seconds_per_unit = match unit {
        "nanosecond" | "nanoseconds" => return Ok((Duration::from_nanos(number), it)),
        "microsecond" | "microseconds" => return Ok((Duration::from_micros(number), it)),
        "millisecond" | "milliseconds" => return Ok((Duration::from_millis(number), it)),
        "second" | "seconds" => 1,
        "minute" | "minutes" => SECONDS_PER_MINUTE,
        "hour" | "hours" => SECONDS_PER_HOUR,
        "day" | "days" => SECONDS_PER_DAY,
        "week" | "weeks" => SECONDS_PER_WEEK,
        unit @ ("month" | "months") => {
            return Err(ParseIntervalError::UnsupportedInterval(unit.to_string()));
        }
        unit => {
            return Err(ParseIntervalError::UnknownUnit(unit.to_string()));
        }
    };
    let seconds = number
        .checked_mul(seconds_per_unit)
        .ok_or_else(|| ParseIntervalError::UnsupportedInterval(value.to_string()))?;

    Ok((Duration::from_secs(seconds), it))
}

#[cfg(test)]
mod tests;
