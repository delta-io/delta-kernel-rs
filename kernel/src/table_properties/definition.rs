//! Typed property definitions and value parsers.
//!
//! Parsers validate one value. Consumers enforce cross-property and operation requirements;
//! collection access attaches the definition's key and raw input to parser errors.

use std::convert::Infallible;
use std::error::Error as StdError;
use std::fmt;
use std::num::NonZero;
use std::result::Result as StdResult;
use std::sync::Arc;
use std::time::Duration;

use super::deserialize::{parse_column_names, parse_non_negative, parse_positive_int};
use super::interval::{ParseIntervalError, parse_interval};
use super::{
    CheckpointPolicy, DataSkippingNumIndexedCols, IsolationLevel, ParquetCompressionCodec,
};
use crate::expressions::ColumnName;
use crate::table_features::ColumnMappingMode;
use crate::{Error, KernelError, Result};

/// A typed property definition with its canonical key, parser, and typed default constructor.
///
/// The parser validates only the raw input and must be pure and deterministic: no side effects
/// or access to `TableProperties`. Compose parsers directly or call [`Self::parse`] on another
/// definition. The default constructor must also be pure and deterministic. Consumers enforce
/// cross-property and operation requirements.
///
/// [`TableProperties`](super::TableProperties) caches stored parsing results. Typed defaults are
/// constructed only for absent keys, without parsing, caching, or adding stored entries.
///
/// Declare definitions used with stored-value caching as `static` items: the cache uses their
/// address. References to a promoted `const` can have different identities at different use sites.
pub struct TableProperty<T> {
    key: &'static str,
    default: fn() -> Option<T>,
    parse: fn(&str) -> Result<T>,
}

impl<T> TableProperty<T> {
    /// Defines a property by its key, typed default constructor, and raw-value parser.
    ///
    /// Both functions must follow [`TableProperty`]'s purity contract. The default constructor
    /// returns `None` when the property has no default. Calling [`Self::parse`] validates only
    /// its argument and does not construct a default.
    ///
    /// ```
    /// use delta_kernel::{KernelError, table_properties::TableProperty};
    ///
    /// let property = TableProperty::new(
    ///     "custom.flag",
    ///     /* default */ || Some(false),
    ///     |raw| Ok(raw.parse::<bool>().map_err(KernelError::generic_err)?),
    /// );
    /// assert_eq!(property.key(), "custom.flag");
    /// assert!(property.parse("true").unwrap());
    /// assert!(!property.parse("false").unwrap());
    /// ```
    pub const fn new(
        key: &'static str,
        default: fn() -> Option<T>,
        parse: fn(&str) -> Result<T>,
    ) -> Self {
        Self {
            key,
            default,
            parse,
        }
    }

    /// Parses and validates one raw value.
    pub fn parse(&self, value: &str) -> Result<T> {
        (self.parse)(value)
    }

    /// Returns the canonical metadata key for this definition.
    pub const fn key(&self) -> &'static str {
        self.key
    }

    pub(super) fn default_value(&self) -> Option<T> {
        (self.default)()
    }
}

impl<T> fmt::Debug for TableProperty<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableProperty")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

/// An error parsing a table property's stored value.
///
/// Collection access returns [`Error::Kernel`] containing
/// [`KernelError::InvalidTableProperty`], retaining this context and its typed parser cause
/// as sources. Conversion to [`KernelError`] also preserves that context.
#[derive(Clone, Debug)]
pub struct TablePropertyError {
    /// Canonical property key.
    pub key: &'static str,
    /// Stored value that failed to parse.
    pub value: String,
    /// The original parser failure, shared with the collection's cached outcome.
    pub source: Arc<Error>,
}

impl fmt::Display for TablePropertyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "Invalid value '{}' for table property '{}': {}",
            self.value, self.key, self.source
        )
    }
}

impl StdError for TablePropertyError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(self.source.as_ref())
    }
}

impl From<TablePropertyError> for KernelError {
    fn from(error: TablePropertyError) -> Self {
        Self::InvalidTableProperty {
            source: Box::new(error),
        }
    }
}

impl From<TablePropertyError> for Error {
    fn from(error: TablePropertyError) -> Self {
        KernelError::from(error).into()
    }
}

/// A value other than `true` or `false`, ignoring ASCII letter case.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("expected a boolean")]
pub struct InvalidBoolean;

/// An opaque reason that a property value is invalid.
///
/// The display message describes the failure; its wording is not a stable classification.
/// [`TablePropertyError`] supplies the property key and rejected value.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("{0}")]
pub struct InvalidPropertyValue(&'static str);

/// Adapts a native value parser while retaining its typed diagnostic source.
pub(super) fn parse_property_value<T, E>(
    value: &str,
    parse: fn(&str) -> StdResult<T, E>,
) -> Result<T>
where
    E: StdError + Send + Sync + 'static,
{
    parse(value).map_err(|source| KernelError::generic_err(source).into())
}

pub(super) fn parse_boolean(value: &str) -> StdResult<bool, InvalidBoolean> {
    if value.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if value.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(InvalidBoolean)
    }
}

pub(super) fn parse_retention_interval(value: &str) -> StdResult<Duration, ParseIntervalError> {
    parse_interval(value, false)
}

pub(super) fn parse_positive(value: &str) -> StdResult<NonZero<u64>, InvalidPropertyValue> {
    parse_positive_int(value).ok_or(InvalidPropertyValue("expected a positive integer"))
}

pub(super) fn parse_nonnegative_i64(value: &str) -> StdResult<i64, InvalidPropertyValue> {
    parse_non_negative(value).ok_or(InvalidPropertyValue("expected a nonnegative integer"))
}

pub(super) fn parse_nonnegative_u64(value: &str) -> StdResult<u64, InvalidPropertyValue> {
    parse_non_negative(value).ok_or(InvalidPropertyValue("expected a nonnegative integer"))
}

pub(super) fn parse_protocol_version(value: &str) -> StdResult<i32, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("expected an integer protocol version"))
}

pub(super) fn parse_string(value: &str) -> StdResult<String, Infallible> {
    Ok(value.to_owned())
}

pub(super) fn parse_column_mapping_mode(
    value: &str,
) -> StdResult<ColumnMappingMode, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("invalid column mapping mode"))
}

pub(super) fn parse_indexed_columns(
    value: &str,
) -> StdResult<DataSkippingNumIndexedCols, InvalidPropertyValue> {
    value
        .try_into()
        .map_err(|_| InvalidPropertyValue("invalid indexed column count"))
}

pub(super) fn parse_column_list(value: &str) -> StdResult<Vec<ColumnName>, InvalidPropertyValue> {
    parse_column_names(value).ok_or(InvalidPropertyValue("invalid column name list"))
}

pub(super) fn parse_isolation_level(
    value: &str,
) -> StdResult<IsolationLevel, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("invalid isolation level"))
}

pub(super) fn parse_checkpoint_policy(
    value: &str,
) -> StdResult<CheckpointPolicy, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("invalid checkpoint policy"))
}

pub(super) fn parse_compression_codec(
    value: &str,
) -> StdResult<ParquetCompressionCodec, InvalidPropertyValue> {
    value
        .parse()
        .map_err(|_| InvalidPropertyValue("invalid Parquet compression codec"))
}

pub(super) fn parse_parquet_format_version(value: &str) -> StdResult<String, InvalidPropertyValue> {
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
    #[case::uppercase_true("TRUE", Ok(true))]
    #[case::uppercase_false("FALSE", Ok(false))]
    #[case::mixed_case("TrUe", Ok(true))]
    #[case::leading_whitespace(" true", Err(InvalidBoolean))]
    #[case::trailing_whitespace("false ", Err(InvalidBoolean))]
    #[case::invalid("invalid", Err(InvalidBoolean))]
    fn custom_definition_preserves_metadata_and_validates_values(
        #[case] raw: &str,
        #[case] expected: StdResult<bool, InvalidBoolean>,
        #[values(|| None, || Some(true))] default: fn() -> Option<bool>,
    ) {
        let property = TableProperty::new("custom.boolean", default, |raw| {
            parse_property_value(raw, parse_boolean)
        });
        assert_eq!(property.key(), "custom.boolean");
        assert_eq!(property.default_value(), default());
        assert_eq!(
            property.parse(raw).map_err(|error| {
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<InvalidBoolean>()
                    .unwrap()
                    .clone()
            }),
            expected,
        );
        static INNER: TableProperty<bool> = TableProperty::new(
            "custom.inner",
            || None,
            |raw| parse_property_value(raw, parse_boolean),
        );
        let composed = TableProperty::new("custom.composed", default, |raw| {
            INNER.parse(raw).map(|value| !value)
        });
        assert_eq!(
            composed.parse(raw).map_err(|error| {
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<InvalidBoolean>()
                    .unwrap()
                    .clone()
            }),
            expected.map(|value| !value)
        );
    }

    #[rstest]
    #[case::positive("12", Some(12), Some(12), Some(12))]
    #[case::zero("0", None, Some(0), Some(0))]
    #[case::negative("-1", None, None, Some(-1))]
    #[case::signed_positive("+1", Some(1), Some(1), Some(1))]
    #[case::largest_protocol_version(
        "2147483647",
        Some(2_147_483_647),
        Some(2_147_483_647),
        Some(i32::MAX)
    )]
    #[case::protocol_overflow("2147483648", Some(2_147_483_648), Some(2_147_483_648), None)]
    #[case::largest_integer(
        "9223372036854775807",
        Some(9_223_372_036_854_775_807),
        Some(i64::MAX),
        None
    )]
    #[case::integer_overflow("9223372036854775808", None, None, None)]
    #[case::fractional("1.5", None, None, None)]
    #[case::whitespace(" 1", None, None, None)]
    fn integer_parsers_enforce_signed_range_and_positivity(
        #[case] raw: &str,
        #[case] positive: Option<u64>,
        #[case] nonnegative: Option<i64>,
        #[case] protocol_version: Option<i32>,
    ) {
        assert_eq!(parse_positive(raw).ok().map(NonZero::get), positive);
        assert_eq!(parse_nonnegative_i64(raw).ok(), nonnegative);
        assert_eq!(
            parse_nonnegative_u64(raw).ok(),
            nonnegative.map(|value| u64::try_from(value).unwrap()),
        );
        assert_eq!(parse_protocol_version(raw).ok(), protocol_version);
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
    fn retention_parser_rejects_nanosecond_units_and_trailing_input(
        #[case] raw: &str,
        #[case] expected: StdResult<Duration, ParseIntervalError>,
    ) {
        assert_eq!(parse_retention_interval(raw), expected);
    }

    #[rstest]
    #[case::quoted_parent("`user.info`.name", Some(vec![ColumnName::new(["user.info", "name"])]))]
    #[case::nested_columns("id,user.age", Some(vec![ColumnName::new(["id"]), ColumnName::new(["user", "age"])]))]
    #[case::unclosed_quote("`unterminated", None)]
    fn column_lists_preserve_path_segments_and_reject_malformed_names(
        #[case] raw: &str,
        #[case] expected: Option<Vec<ColumnName>>,
    ) {
        assert_eq!(parse_column_list(raw).ok(), expected);
    }

    #[test]
    fn domain_parsers_preserve_typed_values_and_reject_unknown_values() {
        assert_eq!(
            parse_column_mapping_mode("name").unwrap(),
            ColumnMappingMode::Name
        );
        assert!(parse_column_mapping_mode("invalid").is_err());
        assert_eq!(
            parse_indexed_columns("-1").unwrap(),
            DataSkippingNumIndexedCols::AllColumns
        );
        assert_eq!(
            parse_indexed_columns("0").unwrap(),
            DataSkippingNumIndexedCols::NumColumns(0)
        );
        assert!(parse_indexed_columns("-2").is_err());
        assert_eq!(
            parse_isolation_level("WriteSerializable").unwrap(),
            IsolationLevel::WriteSerializable
        );
        assert!(parse_isolation_level("Serializabel").is_err());
        assert_eq!(
            parse_checkpoint_policy("classic").unwrap(),
            CheckpointPolicy::Classic
        );
        assert_eq!(parse_checkpoint_policy("v2").unwrap(), CheckpointPolicy::V2);
        assert!(parse_checkpoint_policy("v3").is_err());
        assert_eq!(
            parse_compression_codec("SNAPPY").unwrap(),
            ParquetCompressionCodec::Snappy
        );
        assert_eq!(
            parse_compression_codec("none").unwrap(),
            ParquetCompressionCodec::Uncompressed
        );
        assert!(parse_compression_codec("lzo").is_err());
    }

    #[rstest]
    #[case::v1("1.0.0", true)]
    #[case::v2("2.0.0", true)]
    #[case::v2_minor_patch("2.12.34", true)]
    #[case::unsupported_v1("1.1.0", false)]
    #[case::unsupported_major("3.0.0", false)]
    #[case::missing_patch("2.0", false)]
    #[case::empty_minor("2..0", false)]
    #[case::empty_patch("2.0.", false)]
    #[case::nonnumeric_minor("2.a.0", false)]
    #[case::nonnumeric_patch("2.0.b", false)]
    #[case::extra_component("2.1.2.3", false)]
    #[case::whitespace(" 2.0.0", false)]
    fn parquet_versions_accept_v1_or_complete_numeric_v2_versions(
        #[case] raw: &str,
        #[case] valid: bool,
    ) {
        assert_eq!(
            parse_parquet_format_version(raw).ok(),
            valid.then(|| raw.to_owned())
        );
    }
}
