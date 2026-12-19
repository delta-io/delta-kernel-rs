//! Typed definitions and parsers for individual table properties.

use std::time::Duration;

use super::config::DEFAULT_LOG_RETENTION_DURATION;
use super::deserialize::parse_bool;
use super::interval::{ParseIntervalError, parse_interval};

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

/// Definition of `delta.checkpoint.writeStatsAsJson`.
pub static CHECKPOINT_STATS_AS_JSON: TableProperty<bool, InvalidBoolean> = TableProperty::new(
    "delta.checkpoint.writeStatsAsJson",
    Some("true"),
    parse_boolean,
);

/// Definition of `delta.logRetentionDuration`.
pub static LOG_RETENTION: TableProperty<Duration, ParseIntervalError> = TableProperty::new(
    "delta.logRetentionDuration",
    Some(DEFAULT_LOG_RETENTION_DURATION),
    parse_retention_interval,
);

pub(super) fn parse_boolean(value: &str) -> Result<bool, InvalidBoolean> {
    parse_bool(value).ok_or(InvalidBoolean)
}

pub(super) fn parse_retention_interval(value: &str) -> Result<Duration, ParseIntervalError> {
    parse_interval(value, false)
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
}
