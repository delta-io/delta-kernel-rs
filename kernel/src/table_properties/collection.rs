//! Stored configuration, cached typed access, and raw-value serialization.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::ptr::from_ref;
use std::result::Result as StdResult;
use std::sync::{Arc, OnceLock};

use serde::{Deserialize, Serialize};

use super::catalog::{is_known_stored_property, validate_known_properties};
use super::definition::{TableProperty, TablePropertyError};
use crate::expressions::Scalar;
use crate::schema::DataType;
use crate::schema::derive_macro_utils::ToDataType;
use crate::{Error, KernelError, KernelResult, Result};

/// Stored table properties with lazy, cached typed access.
///
/// Construction preserves every raw entry without parsing. [`Self::get`] and
/// [`Self::get_or_default`] parse only the requested stored value and cache successes and failures.
/// Each entry caches the first static definition used to read it. Other definitions of the same
/// key use their own parser without replacing that cache.
/// Typed defaults apply only to absent keys and are neither parsed nor cached.
/// Raw strings remain available through [`Self::get_raw`] and [`Self::iter`] for serialization
/// and property repair.
///
/// Typed access returns [`crate::Error::Kernel`] containing
/// [`KernelError::InvalidTableProperty`] on parse failure. Its source is a
/// [`TablePropertyError`] preserving the property key, raw input, and typed parser error.
///
/// Cloning copies raw configuration and starts with empty parse and unknown-property caches.
/// Snapshots share this collection through metadata. Operation-specific requirements are checked
/// by consumers; [`Self::validate_known`] explicitly audits stored values.
///
/// ```
/// use std::collections::HashMap;
/// use delta_kernel::table_properties::{APPEND_ONLY_PROPERTY, TableProperties};
///
/// let properties = TableProperties::new(HashMap::from([("delta.appendOnly".to_owned(), "true".to_owned())]));
/// assert_eq!(properties.get(&APPEND_ONLY_PROPERTY)?, Some(true));
/// # Ok::<(), delta_kernel::Error>(())
/// ```
#[derive(Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TableProperties {
    configuration: HashMap<String, PropertyEntry>,
    #[serde(skip)]
    unknown: OnceLock<HashMap<String, String>>,
}

/// Retains the original input and the first definition's cached parse outcome.
#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct PropertyEntry {
    raw: String,
    #[serde(skip)]
    parsed: OnceLock<Box<dyn Any + Send + Sync>>,
}

impl fmt::Debug for TableProperties {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableProperties")
            .field("configuration", &self.configuration)
            .finish_non_exhaustive()
    }
}

impl Clone for TableProperties {
    fn clone(&self) -> Self {
        Self {
            configuration: self.configuration.clone(),
            unknown: OnceLock::new(),
        }
    }
}

impl PartialEq for TableProperties {
    fn eq(&self, other: &Self) -> bool {
        self.configuration == other.configuration
    }
}

impl Eq for TableProperties {}

impl From<HashMap<String, String>> for TableProperties {
    fn from(configuration: HashMap<String, String>) -> Self {
        Self::new(configuration)
    }
}

impl From<TableProperties> for HashMap<String, String> {
    fn from(properties: TableProperties) -> Self {
        properties
            .configuration
            .into_iter()
            .map(|(key, entry)| (key, entry.raw))
            .collect()
    }
}

impl<K: Into<String>, V: Into<String>> FromIterator<(K, V)> for TableProperties {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(entries: I) -> Self {
        Self {
            configuration: entries
                .into_iter()
                .map(|(key, raw)| (key.into(), PropertyEntry::new(raw.into())))
                .collect(),
            unknown: OnceLock::new(),
        }
    }
}

// Metadata stores Arc<TableProperties> so snapshots share parsed values. These adapters keep
// Metadata's derived schema and Scalar encoding identical to HashMap<String, String>.
impl ToDataType for Arc<TableProperties> {
    fn to_data_type() -> DataType {
        HashMap::<String, String>::to_data_type()
    }
}

impl From<Arc<TableProperties>> for Scalar {
    fn from(properties: Arc<TableProperties>) -> Self {
        HashMap::<String, String>::from(Arc::unwrap_or_clone(properties)).into()
    }
}

impl TryFrom<Scalar> for Arc<TableProperties> {
    type Error = KernelError;

    fn try_from(value: Scalar) -> KernelResult<Self> {
        HashMap::<String, String>::try_from(value)
            .map(|configuration| Arc::new(TableProperties::new(configuration)))
    }
}

impl TableProperties {
    /// Takes ownership of stored configuration without parsing its values.
    pub fn new(configuration: HashMap<String, String>) -> Self {
        configuration.into_iter().collect()
    }

    /// Returns the original raw value for a key without parsing it.
    pub fn get_raw(&self, key: &str) -> Option<&str> {
        self.configuration.get(key).map(|entry| entry.raw.as_str())
    }

    /// Iterates over every original key and value without parsing them.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        self.configuration
            .iter()
            .map(|(key, entry)| (key.as_str(), entry.raw.as_str()))
    }

    /// Returns the number of stored configuration entries.
    pub fn len(&self) -> usize {
        self.configuration.len()
    }

    /// Returns whether the stored configuration is empty.
    pub fn is_empty(&self) -> bool {
        self.configuration.is_empty()
    }

    /// Returns whether the raw configuration contains a key.
    pub fn contains_key(&self, key: &str) -> bool {
        self.configuration.contains_key(key)
    }

    /// Returns unrecognized keys and their original values, caching the map on first access.
    ///
    /// Known keys with malformed values remain known and are available through [`Self::get_raw`].
    pub fn unknown_properties(&self) -> &HashMap<String, String> {
        self.unknown.get_or_init(|| {
            self.iter()
                .filter(|(key, _)| !is_known_stored_property(key))
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .collect()
        })
    }

    /// Validates present built-in stored properties without applying defaults.
    ///
    /// Unknown keys, CHECK constraint text, and protocol-construction signals are not parsed.
    /// Consumers separately enforce cross-property invariants and operation requirements.
    /// Failures use [`KernelError::InvalidTableProperty`], retaining the property context and
    /// typed parser error as sources.
    pub fn validate_known(&self) -> Result<()> {
        validate_known_properties(self)
    }

    /// Returns the parsed value, or `None` if the property is absent.
    ///
    /// Invalid present values return an error. Cached values are cloned and parser failures are
    /// shared. Failures
    /// are wrapped in [`crate::Error::Kernel`]. Reads with another definition of the same key use
    /// that definition's parser.
    pub fn get<T>(&self, property: &'static TableProperty<T>) -> Result<Option<T>>
    where
        T: Clone + Send + Sync + 'static,
    {
        self.configuration
            .get(property.key())
            .map(|entry| entry.get(property))
            .transpose()
            .map_err(Into::into)
    }

    /// Returns the parsed value or the definition's default when the property is absent.
    ///
    /// Returns `None` when neither a value nor a default exists. The default constructor runs
    /// only for an absent key, without parsing or caching its typed result. An invalid present
    /// value remains an error and never invokes the default constructor.
    pub fn get_or_default<T>(&self, property: &'static TableProperty<T>) -> Result<Option<T>>
    where
        T: Clone + Send + Sync + 'static,
    {
        if let Some(entry) = self.configuration.get(property.key()) {
            return entry.get(property).map(Some).map_err(Into::into);
        }
        Ok(property.default_value())
    }

    /// Returns the parsed value or typed default, failing when neither exists.
    ///
    /// Use this for properties whose consumers require a value. An absent key with no declared
    /// default returns a missing-data error. Invalid stored values retain their property key,
    /// rejected input, and parser error. Stored values use the same parse cache as
    /// [`Self::get_or_default`].
    pub fn get_effective<T>(&self, property: &'static TableProperty<T>) -> Result<T>
    where
        T: Clone + Send + Sync + 'static,
    {
        self.get_or_default(property)?.ok_or_else(|| {
            KernelError::missing_data(format!(
                "table property '{}' has no stored value or default",
                property.key()
            ))
            .into()
        })
    }

    pub(crate) fn insert(&mut self, key: String, value: String) -> Option<String> {
        self.unknown.take();
        self.configuration
            .insert(key, PropertyEntry::new(value))
            .map(|entry| entry.raw)
    }

    pub(crate) fn remove(&mut self, key: &str) -> Option<String> {
        self.unknown.take();
        self.configuration.remove(key).map(|entry| entry.raw)
    }
}

impl PropertyEntry {
    fn new(raw: String) -> Self {
        Self {
            raw,
            parsed: OnceLock::new(),
        }
    }

    /// Parses using this definition, caching only the first definition's value or error.
    ///
    /// Alternate definitions use their own parser so a key cannot reuse another parser's result
    /// or accumulate unbounded cache entries.
    fn get<T>(&self, property: &'static TableProperty<T>) -> StdResult<T, TablePropertyError>
    where
        T: Clone + Send + Sync + 'static,
    {
        let definition = from_ref(property).addr();
        let parsed = self
            .parsed
            .get_or_init(|| Box::new((definition, property.parse(&self.raw).map_err(Arc::new))));
        let result = match parsed.downcast_ref::<(usize, StdResult<T, Arc<Error>>)>() {
            Some((cached_definition, result)) if *cached_definition == definition => result.clone(),
            _ => property.parse(&self.raw).map_err(Arc::new),
        };
        with_context(property, &self.raw, result)
    }
}

impl Clone for PropertyEntry {
    fn clone(&self) -> Self {
        Self::new(self.raw.clone())
    }
}

impl PartialEq for PropertyEntry {
    fn eq(&self, other: &Self) -> bool {
        self.raw == other.raw
    }
}

impl Eq for PropertyEntry {}

impl fmt::Debug for PropertyEntry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.raw.fmt(formatter)
    }
}

/// Adds the property key and raw input to a parser error.
fn with_context<T>(
    property: &TableProperty<T>,
    raw: &str,
    parsed: StdResult<T, Arc<Error>>,
) -> StdResult<T, TablePropertyError> {
    parsed.map_err(|source| TablePropertyError {
        key: property.key(),
        value: raw.to_owned(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use std::backtrace::Backtrace;
    use std::error::Error as StdError;
    use std::io::Error as IoError;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rstest::rstest;

    use super::*;
    use crate::actions::Metadata;
    use crate::table_properties::ParquetCompressionCodec::Uncompressed;
    use crate::table_properties::catalog::*;
    use crate::table_properties::definition::{
        InvalidBoolean, InvalidPropertyValue, parse_boolean, parse_nonnegative_u64,
        parse_property_value, parse_string,
    };
    use crate::table_properties::{
        CHECKPOINT_WRITE_STATS_AS_JSON, LOG_RETENTION_DURATION, ParseIntervalError,
    };
    use crate::unit_test_utils::{assert_error_source, assert_table_property_error};

    static EFFECTIVE_BOOLEAN: TableProperty<bool> = TableProperty::new(
        "custom.effective",
        /* default */ || Some(false),
        |raw| parse_property_value(raw, parse_boolean),
    );
    static REQUIRED_BOOLEAN: TableProperty<bool> = TableProperty::new(
        "custom.required",
        /* default */ || None,
        |raw| parse_property_value(raw, parse_boolean),
    );

    #[rstest]
    #[case(None, None)]
    #[case(Some("true"), Some(true))]
    #[case(Some("false"), Some(false))]
    fn custom_property_without_default(#[case] raw: Option<&str>, #[case] expected: Option<bool>) {
        static PROPERTY: TableProperty<bool> = TableProperty::new(
            "custom.boolean",
            /* default */ || None,
            |raw| parse_property_value(raw, parse_boolean),
        );
        let property = &PROPERTY;
        let map = raw
            .map(|value| ("custom.boolean".into(), value.into()))
            .into_iter()
            .collect();
        let properties = TableProperties::new(map);

        assert_eq!(properties.get(property).unwrap(), expected);
        assert_eq!(properties.get_or_default(property).unwrap(), expected);
    }

    #[test]
    fn access_preserves_invalid_and_unknown_values_without_parsing_them() {
        // GIVEN: a valid boolean beside an invalid retention interval and an unknown key.
        let map = HashMap::from([
            (CHECKPOINT_WRITE_STATS_AS_JSON.into(), "false".into()),
            (LOG_RETENTION_DURATION.into(), "interval 1 day junk".into()),
            ("custom.property".into(), "raw value".into()),
        ]);
        let properties = TableProperties::new(map);

        // WHEN: only the boolean is requested.
        assert_eq!(
            properties
                .get(&CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY)
                .unwrap(),
            Some(false)
        );

        // THEN: unrelated values are untouched, and requesting the invalid interval reports why.
        assert_eq!(properties.get_raw("custom.property"), Some("raw value"));
        let error = properties
            .get_or_default(&LOG_RETENTION_DURATION_PROPERTY)
            .unwrap_err();
        let contextual = assert_table_property_error::<ParseIntervalError>(&error);
        assert_eq!(contextual.key, LOG_RETENTION_DURATION);
        assert_eq!(contextual.value, "interval 1 day junk");
        assert_eq!(
            assert_error_source::<ParseIntervalError>(&error).clone(),
            ParseIntervalError::ParseIntError("junk".into())
        );
        assert_eq!(
            properties.get_raw(LOG_RETENTION_DURATION),
            Some("interval 1 day junk")
        );

        let message = error.to_string();
        assert!(message.contains(LOG_RETENTION_DURATION), "{message}");
        assert!(message.contains("interval 1 day junk"), "{message}");
        assert!(
            message.contains(
                &assert_error_source::<ParseIntervalError>(&error)
                    .clone()
                    .to_string()
            ),
            "{message}"
        );
    }

    #[test]
    fn unknown_properties_are_classified_by_key_without_parsing_values() {
        let configuration: HashMap<String, String> = HashMap::from([
            (LOG_RETENTION_DURATION.into(), "invalid interval".into()),
            ("delta.appendOnly".into(), "invalid boolean".into()),
            ("delta.constraints.MyRule".into(), "x > 0".into()),
            ("delta.feature.rowTracking".into(), "invalid signal".into()),
            ("delta.feature.".into(), "empty name".into()),
            ("custom.key".into(), "custom value".into()),
        ]);

        let properties = TableProperties::new(configuration);
        assert_eq!(
            properties.unknown_properties(),
            &HashMap::from([
                ("delta.feature.rowTracking".into(), "invalid signal".into()),
                ("delta.feature.".into(), "empty name".into()),
                ("custom.key".into(), "custom value".into()),
            ])
        );
        assert!(properties.get(&LOG_RETENTION_DURATION_PROPERTY).is_err());
    }

    #[rstest]
    #[case::retention(
        "delta.logRetentionDuration",
        "interval 1 day junk",
        "Unable to parse 'junk' as a number",
        |source: &(dyn StdError + 'static)| source.source().unwrap().source().unwrap().is::<ParseIntervalError>()
    )]
    #[case::boolean(
        "delta.appendOnly",
        "maybe",
        "expected a boolean",
        |source: &(dyn StdError + 'static)| source.source().unwrap().source().unwrap().is::<InvalidBoolean>()
    )]
    #[case::integer(
        "delta.checkpointInterval",
        "0",
        "expected a positive integer",
        |source: &(dyn StdError + 'static)| source.source().unwrap().source().unwrap().is::<InvalidPropertyValue>()
    )]
    fn full_audit_validates_known_values_and_ignores_unknown_values(
        #[case] key: &str,
        #[case] raw: &str,
        #[case] reason: &str,
        #[case] has_typed_source: fn(&(dyn StdError + 'static)) -> bool,
    ) {
        // GIVEN: valid fixed properties accompany opaque CHECK SQL and raw CREATE feature signals.
        let mut properties: TableProperties = [
            ("delta.appendOnly", "true"),
            ("custom.key", "arbitrary"),
            ("delta.constraints.c", "not ( valid sql"),
            ("delta.feature.rowTracking", "garbage"),
            ("delta.feature.", "garbage"),
        ]
        .into_iter()
        .collect();

        // WHEN: an audit succeeds, then a recognized property's value becomes malformed.
        properties.validate_known().unwrap();
        properties.insert(key.to_owned(), raw.to_owned());
        let error = properties.validate_known().unwrap_err();

        // THEN: the error retains its property classification, input context, and typed source.
        let Error::Kernel(kernel_error) = &error else {
            panic!("unexpected error: {error:?}");
        };
        let KernelError::InvalidTableProperty { source } = kernel_error.without_backtrace() else {
            panic!("unexpected error: {error:?}");
        };
        assert!(has_typed_source(source.as_ref()), "{source:?}");
        let parser = source.source().unwrap();
        assert_eq!(parser.source().unwrap().to_string(), reason);
        assert_eq!(
            source.to_string(),
            format!("Invalid value '{raw}' for table property '{key}': {parser}")
        );
    }

    #[rstest]
    #[case::stored(Some("0:9"), Some(9), 0)]
    #[case::invalid(Some("1:invalid"), None, 1)]
    #[case::default(None, Some(7), 2)]
    fn repeated_reads_cache_stored_results_and_construct_only_missing_defaults(
        #[case] raw: Option<&str>,
        #[case] expected: Option<u64>,
        #[case] counter: usize,
    ) {
        static PARSES: [AtomicUsize; 3] = [const { AtomicUsize::new(0) }; 3];
        fn parse_counted(raw: &str) -> StdResult<u64, InvalidPropertyValue> {
            let (counter, value) = raw.split_once(':').unwrap();
            PARSES[counter.parse::<usize>().unwrap()].fetch_add(1, Ordering::SeqCst);
            parse_nonnegative_u64(value)
        }
        static DEFAULT_CONSTRUCTIONS: [AtomicUsize; 3] = [const { AtomicUsize::new(0) }; 3];
        fn make_default<const CASE: usize>() -> Option<u64> {
            // Test-only instrumentation observes whether the fallback is evaluated.
            DEFAULT_CONSTRUCTIONS[CASE].fetch_add(1, Ordering::SeqCst);
            Some(7)
        }
        static DEFINITIONS: [TableProperty<u64>; 3] = [
            TableProperty::new("custom.counted", make_default::<0>, |raw| {
                parse_property_value(raw, parse_counted)
            }),
            TableProperty::new("custom.counted", make_default::<1>, |raw| {
                parse_property_value(raw, parse_counted)
            }),
            TableProperty::new("custom.counted", make_default::<2>, |raw| {
                parse_property_value(raw, parse_counted)
            }),
        ];
        let property = &DEFINITIONS[counter];

        // GIVEN: each case independently counts stored parsing and typed default construction.
        let configuration = raw
            .into_iter()
            .map(|value| (property.key().to_owned(), value.to_owned()))
            .collect();
        let properties = TableProperties::new(configuration);
        assert_eq!(PARSES[counter].load(Ordering::SeqCst), 0);

        // WHEN: the same property is accessed repeatedly, with and without its default.
        for _ in 0..2 {
            let stored = properties.get(property);
            let resolved = properties.get_or_default(property);
            let effective = properties.get_effective(property);

            // THEN: invalid values remain errors; an absent stored value remains absent.
            match (raw, expected) {
                (None, Some(value)) => {
                    assert_eq!(stored.unwrap(), None);
                    assert_eq!(resolved.unwrap(), Some(value));
                    assert_eq!(effective.unwrap(), value);
                }
                (Some(_), Some(value)) => {
                    assert_eq!(stored.unwrap(), Some(value));
                    assert_eq!(resolved.unwrap(), Some(value));
                    assert_eq!(effective.unwrap(), value);
                }
                (Some(raw), None) => {
                    for error in [
                        stored.unwrap_err(),
                        resolved.unwrap_err(),
                        effective.unwrap_err(),
                    ] {
                        let contextual =
                            assert_table_property_error::<InvalidPropertyValue>(&error);
                        assert_eq!(contextual.key, property.key());
                        assert_eq!(contextual.value, raw);
                        assert_eq!(
                            assert_error_source::<InvalidPropertyValue>(&error).clone(),
                            parse_nonnegative_u64("invalid").unwrap_err()
                        );
                        let message = error.to_string();
                        assert!(message.contains(raw), "{message}");
                        assert!(message.contains(property.key()), "{message}");
                        assert!(
                            message.contains(
                                &assert_error_source::<InvalidPropertyValue>(&error)
                                    .clone()
                                    .to_string()
                            ),
                            "{message}"
                        );
                    }
                }
                (None, None) => unreachable!(),
            }
        }
        if raw.is_none() {
            // WHEN: another table reads the same default.
            let other = TableProperties::default();
            assert_eq!(other.get_or_default(property).unwrap(), expected);

            // THEN: neither table gains a stored entry and the typed default needs no parsing.
            assert!(properties.is_empty());
            assert!(other.is_empty());
        }
        assert_eq!(
            PARSES[counter].load(Ordering::SeqCst),
            usize::from(raw.is_some())
        );
        assert_eq!(
            DEFAULT_CONSTRUCTIONS[counter].load(Ordering::SeqCst) > 0,
            raw.is_none()
        );
    }

    #[rstest]
    #[case::stored(Some("0:true"), 0, Ok(Some(true)))]
    #[case::default(None, 1, Ok(Some(true)))]
    #[case::invalid(Some("2:invalid"), 2, Err("invalid flag"))]
    #[case::backtraced_invalid(Some("3:invalid"), 3, Err("invalid flag"))]
    fn concurrent_reads_cache_stored_results_without_parsing_defaults(
        #[case] raw: Option<&str>,
        #[case] counter: usize,
        #[case] expected: StdResult<Option<bool>, &str>,
    ) {
        static PARSES: [AtomicUsize; 4] = [const { AtomicUsize::new(0) }; 4];
        fn parse_counted(raw: &str) -> Result<bool> {
            let (counter, value) = raw.split_once(':').unwrap();
            let counter = counter.parse::<usize>().unwrap();
            PARSES[counter].fetch_add(1, Ordering::SeqCst);
            parse_boolean(value).map_err(|_| {
                let source = KernelError::generic_err(IoError::other("invalid flag"));
                if counter == 3 {
                    KernelError::Backtraced {
                        source: Box::new(source),
                        backtrace: Box::new(Backtrace::force_capture()),
                    }
                    .into()
                } else {
                    source.into()
                }
            })
        }
        static PROPERTY: TableProperty<bool> = TableProperty::new(
            "custom.concurrent",
            /* default */ || Some(true),
            parse_counted,
        );

        // GIVEN: readers share a stored value, non-Clone I/O failure, or typed default.
        let properties = TableProperties::new(
            raw.into_iter()
                .map(|raw| (PROPERTY.key().to_owned(), raw.to_owned()))
                .collect(),
        );
        let barrier = Barrier::new(8);
        let mut shared_failure = None;

        // WHEN: readers request the same property concurrently.
        std::thread::scope(|scope| {
            let readers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        properties.get_or_default(&PROPERTY)
                    })
                })
                .collect();

            // THEN: readers receive the value or share the original failure and backtrace.
            for reader in readers {
                match expected {
                    Ok(expected) => assert_eq!(reader.join().unwrap().unwrap(), expected),
                    Err(reason) => {
                        let error = reader.join().unwrap().unwrap_err();
                        let context = assert_table_property_error::<IoError>(&error);
                        assert_eq!(context.key, PROPERTY.key());
                        assert_eq!(context.value, raw.unwrap());
                        assert_eq!(assert_error_source::<IoError>(&error).to_string(), reason);
                        assert!(context.source().unwrap().is::<Error>());
                        let Error::Kernel(source) = context.source.as_ref() else {
                            panic!("expected original Kernel I/O failure");
                        };
                        assert_eq!(
                            matches!(source, KernelError::Backtraced { .. }),
                            counter == 3
                        );
                        if let Some(original) = &shared_failure {
                            assert!(Arc::ptr_eq(original, &context.source));
                        } else {
                            shared_failure = Some(Arc::clone(&context.source));
                        }
                    }
                }
            }
        });
        if let Some(original) = shared_failure {
            // WHEN: a later access reads the same cached failure.
            let error = properties.get(&PROPERTY).unwrap_err();
            // THEN: it retains the original allocation instead of rerunning the parser.
            assert!(Arc::ptr_eq(
                &original,
                &assert_table_property_error::<IoError>(&error).source
            ));
        }
        assert_eq!(
            PARSES[counter].load(Ordering::SeqCst),
            usize::from(raw.is_some())
        );
    }

    #[rstest]
    #[case::stored(true)]
    #[case::defaults(false)]
    fn same_key_definitions_keep_their_parsers_and_typed_defaults(#[case] stored: bool) {
        fn parse_inverted(raw: &str) -> StdResult<bool, InvalidBoolean> {
            parse_boolean(raw).map(|value| !value)
        }
        static BOOLEAN: TableProperty<bool> = TableProperty::new(
            "custom.shared",
            /* default */ || Some(true),
            |raw| parse_property_value(raw, parse_boolean),
        );
        static INVERTED: TableProperty<bool> = TableProperty::new(
            "custom.shared",
            /* default */ || Some(false),
            |raw| parse_property_value(raw, parse_inverted),
        );
        static STRING: TableProperty<String> = TableProperty::new(
            "custom.shared",
            /* default */ || Some("raw default".to_owned()),
            |raw| parse_property_value(raw, parse_string),
        );

        // GIVEN: same-key definitions differ in parser, default, or result type.
        let properties = TableProperties::new(
            stored
                .then_some((BOOLEAN.key().to_owned(), "true".to_owned()))
                .into_iter()
                .collect(),
        );

        for _ in 0..2 {
            // WHEN: reads using the different definitions are interleaved.
            let boolean = properties.get_or_default(&BOOLEAN).unwrap();
            let inverted = properties.get_or_default(&INVERTED).unwrap();
            let string = properties.get_or_default(&STRING).unwrap();

            // THEN: each definition retains its own result.
            assert_eq!(boolean, Some(true));
            assert_eq!(inverted, Some(false));
            assert_eq!(
                string.as_deref(),
                Some(if stored { "true" } else { "raw default" })
            );
        }
    }

    #[test]
    fn metadata_updates_invalidate_caches_without_changing_the_source() {
        // GIVEN: shared metadata with initialized value and unknown-property caches.
        let original = Metadata::default()
            .with_configuration_entry(APPEND_ONLY_PROPERTY.key(), "true")
            .with_configuration_entry("custom.key", "raw");
        assert_eq!(
            original
                .table_properties()
                .get(&APPEND_ONLY_PROPERTY)
                .unwrap(),
            Some(true)
        );
        let unknown = original.table_properties().unknown_properties();
        let cloned = original.clone();
        assert!(std::ptr::eq(
            original.table_properties(),
            cloned.table_properties()
        ));
        assert!(std::ptr::eq(
            unknown,
            cloned.table_properties().unknown_properties()
        ));

        // WHEN: a clone changes a cached property and adds an unknown entry.
        let changed = cloned
            .with_configuration_entry(APPEND_ONLY_PROPERTY.key(), "invalid")
            .with_configuration_entry("custom.new", "new raw");

        // THEN: the changed version reports the new error and unknown set; the source stays valid.
        assert_eq!(
            assert_table_property_error::<InvalidBoolean>(
                &changed
                    .table_properties()
                    .get(&APPEND_ONLY_PROPERTY)
                    .unwrap_err()
            )
            .value,
            "invalid"
        );
        assert!(
            changed
                .table_properties()
                .unknown_properties()
                .contains_key("custom.new")
        );
        assert_eq!(
            original
                .table_properties()
                .get(&APPEND_ONLY_PROPERTY)
                .unwrap(),
            Some(true)
        );
        assert!(
            !original
                .table_properties()
                .unknown_properties()
                .contains_key("custom.new")
        );

        // WHEN: removing the invalid property creates another metadata version.
        let removed =
            changed.with_configuration_keys_unset([APPEND_ONLY_PROPERTY.key(), "custom.new"]);

        // THEN: stored access observes absence and defaulted access resolves the defined default.
        assert_eq!(
            removed
                .table_properties()
                .get(&APPEND_ONLY_PROPERTY)
                .unwrap(),
            None
        );
        assert_eq!(
            removed
                .table_properties()
                .get_or_default(&APPEND_ONLY_PROPERTY)
                .unwrap(),
            Some(false)
        );
        assert!(
            !removed
                .table_properties()
                .unknown_properties()
                .contains_key("custom.new")
        );
    }

    #[test]
    fn metadata_serialization_preserves_raw_values_after_cached_access() {
        // GIVEN: metadata with an alias, a malformed known value, and an unknown property.
        let metadata = Metadata::default()
            .with_configuration_entry(PARQUET_COMPRESSION_CODEC_PROPERTY.key(), "NONE")
            .with_configuration_entry(LOG_RETENTION_DURATION_PROPERTY.key(), "broken interval")
            .with_configuration_entry("custom.key", "raw value");
        let properties = metadata.table_properties();
        assert_eq!(
            properties.get(&PARQUET_COMPRESSION_CODEC_PROPERTY).unwrap(),
            Some(Uncompressed)
        );
        assert!(properties.get(&LOG_RETENTION_DURATION_PROPERTY).is_err());
        properties.unknown_properties();

        // WHEN: the populated caches cross the JSON and scalar metadata boundaries.
        let json = serde_json::to_value(&metadata).unwrap();
        assert_eq!(
            json["configuration"],
            serde_json::to_value(HashMap::from(properties.clone())).unwrap()
        );
        let json_roundtrip: Metadata = serde_json::from_value(json).unwrap();
        let scalar_roundtrip = Metadata::try_from(Scalar::from(metadata.clone())).unwrap();
        let binary_roundtrip =
            bincode::deserialize(&bincode::serialize(&metadata).unwrap()).unwrap();

        // THEN: serialization retains the exact raw map and reconstructed metadata can parse
        // lazily.
        for decoded in [json_roundtrip, scalar_roundtrip, binary_roundtrip] {
            assert_eq!(decoded.configuration(), metadata.configuration());
            assert_eq!(
                decoded
                    .table_properties()
                    .get(&PARQUET_COMPRESSION_CODEC_PROPERTY)
                    .unwrap(),
                Some(Uncompressed)
            );
            assert_eq!(
                assert_table_property_error::<ParseIntervalError>(
                    &decoded
                        .table_properties()
                        .get(&LOG_RETENTION_DURATION_PROPERTY)
                        .unwrap_err()
                )
                .value,
                "broken interval"
            );
        }
    }

    #[rstest]
    #[case::valid("true", Ok(Some(true)))]
    #[case::invalid("invalid", Err(InvalidBoolean))]
    fn raw_configuration_round_trips_after_cached_access(
        #[case] raw: &str,
        #[case] expected: StdResult<Option<bool>, InvalidBoolean>,
    ) {
        static PROPERTY: TableProperty<bool> = TableProperty::new(
            "custom.boolean",
            /* default */ || None,
            |raw| parse_property_value(raw, parse_boolean),
        );

        // GIVEN: stored values include an opaque entry and a typed value that may be invalid.
        let configuration = HashMap::from([
            (PROPERTY.key().to_owned(), raw.to_owned()),
            ("custom.opaque".to_owned(), "unparsed".to_owned()),
        ]);
        let properties: TableProperties = configuration.clone().into();
        assert_eq!(
            properties
                .get(&PROPERTY)
                .map_err(|error| { assert_error_source::<InvalidBoolean>(&error).clone() }),
            expected
        );

        // WHEN: cached properties pass through metadata's JSON and scalar encodings.
        let json = serde_json::to_value(&properties).unwrap();
        assert_eq!(json, serde_json::to_value(&configuration).unwrap());
        let shared = Arc::new(properties);
        let scalar = Scalar::from(shared.clone());
        let decoded = [
            serde_json::from_value::<TableProperties>(json).unwrap(),
            Arc::unwrap_or_clone(Arc::<TableProperties>::try_from(scalar).unwrap()),
        ];

        // THEN: each encoding preserves the raw map, including invalid and opaque values.
        assert_eq!(
            Arc::<TableProperties>::to_data_type(),
            HashMap::<String, String>::to_data_type(),
        );
        for decoded in decoded {
            assert_eq!(&decoded, shared.as_ref());
            assert_eq!(decoded.len(), configuration.len());
            assert!(decoded.contains_key(PROPERTY.key()));
            assert!(!decoded.contains_key("missing"));
            assert_eq!(decoded.get_raw(PROPERTY.key()), Some(raw));
            assert_eq!(decoded.get_raw("missing"), None);
            assert_eq!(decoded.iter().len(), configuration.len());
            assert_eq!(
                decoded.iter().collect::<HashMap<_, _>>(),
                configuration
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str()))
                    .collect(),
            );
            assert_eq!(
                decoded
                    .get(&PROPERTY)
                    .map_err(|error| { assert_error_source::<InvalidBoolean>(&error).clone() }),
                expected
            );
            assert_eq!(HashMap::<String, String>::from(decoded), configuration);
        }
        assert_eq!(
            shared
                .get(&PROPERTY)
                .map_err(|error| assert_error_source::<InvalidBoolean>(&error).clone()),
            expected
        );
    }

    #[rstest]
    #[case::replace(Some("false"), Ok(Some(false)))]
    #[case::invalid(Some("invalid"), Err(InvalidBoolean))]
    #[case::remove(None, Ok(None))]
    fn edits_invalidate_cached_results_and_preserve_clones(
        #[values("true", "invalid")] initial: &str,
        #[case] replacement: Option<&str>,
        #[case] expected: StdResult<Option<bool>, InvalidBoolean>,
    ) {
        static PROPERTY: TableProperty<bool> = TableProperty::new(
            "custom.boolean",
            /* default */ || None,
            |raw| parse_property_value(raw, parse_boolean),
        );

        // GIVEN: caches for parsed values and unknown properties are populated before cloning.
        let mut properties: TableProperties = [(PROPERTY.key(), initial)].into_iter().collect();
        let initial_result = properties.get(&PROPERTY).map_err(|error| {
            let contextual = assert_table_property_error::<InvalidBoolean>(&error);
            (
                contextual.key,
                contextual.value.clone(),
                assert_error_source::<InvalidBoolean>(&error).clone(),
            )
        });
        assert_eq!(
            initial_result,
            PROPERTY.parse(initial).map(Some).map_err(|source| {
                (
                    PROPERTY.key(),
                    initial.to_owned(),
                    assert_error_source::<InvalidBoolean>(&source).clone(),
                )
            }),
        );
        let initial_unknown = HashMap::from([(PROPERTY.key().to_owned(), initial.to_owned())]);
        assert_eq!(properties.unknown_properties(), &initial_unknown);
        let original = properties.clone();
        assert_eq!(original.unknown_properties(), &initial_unknown);
        assert_eq!(original, properties);

        // WHEN: a stored value is replaced or removed.
        let previous = match replacement {
            Some(raw) => properties.insert(PROPERTY.key().to_owned(), raw.to_owned()),
            None => properties.remove(PROPERTY.key()),
        };

        // THEN: reads use the edit while the clone retains the original value.
        assert_eq!(previous.as_deref(), Some(initial));
        assert_eq!(
            properties
                .get(&PROPERTY)
                .map_err(|error| { assert_error_source::<InvalidBoolean>(&error).clone() }),
            expected
        );
        assert_eq!(properties.is_empty(), replacement.is_none());
        assert_eq!(original.get_raw(PROPERTY.key()), Some(initial));
        assert_eq!(
            original.get(&PROPERTY).map_err(|error| {
                let contextual = assert_table_property_error::<InvalidBoolean>(&error);
                (
                    contextual.key,
                    contextual.value.clone(),
                    assert_error_source::<InvalidBoolean>(&error).clone(),
                )
            }),
            initial_result,
        );
        assert_eq!(original == properties, replacement == Some(initial));
        let mut expected_unknown: HashMap<String, String> = replacement
            .into_iter()
            .map(|raw| (PROPERTY.key().to_owned(), raw.to_owned()))
            .collect();
        assert_eq!(properties.unknown_properties(), &expected_unknown);
        assert_eq!(original.unknown_properties(), &initial_unknown);

        // WHEN: an unknown key is added after classification.
        properties.insert("custom.other".into(), "raw value".into());
        expected_unknown.insert("custom.other".into(), "raw value".into());

        // THEN: the cached map includes the addition while the clone remains unchanged.
        assert_eq!(properties.unknown_properties(), &expected_unknown);
        assert_eq!(original.unknown_properties(), &initial_unknown);

        // WHEN: a built-in property is added after classification.
        properties.insert(APPEND_ONLY_PROPERTY.key().into(), "false".into());

        // THEN: known keys remain excluded from both collections' unknown-property maps.
        assert_eq!(properties.unknown_properties(), &expected_unknown);
        assert_eq!(original.unknown_properties(), &initial_unknown);
    }

    #[rstest]
    #[case::stored(&EFFECTIVE_BOOLEAN, Some("true"), Ok(true))]
    #[case::default(&EFFECTIVE_BOOLEAN, None, Ok(false))]
    #[case::invalid_stored(&EFFECTIVE_BOOLEAN, Some("invalid"), Err("Invalid value 'invalid'"))]
    #[case::stored_without_default(&REQUIRED_BOOLEAN, Some("false"), Ok(false))]
    #[case::missing(&REQUIRED_BOOLEAN, None, Err("has no stored value or default"))]
    fn effective_access_resolves_values_and_reports_missing_or_invalid_inputs(
        #[case] property: &'static TableProperty<bool>,
        #[case] raw: Option<&str>,
        #[case] expected: StdResult<bool, &str>,
    ) {
        // GIVEN: a required value may be stored, defaulted, missing, or malformed.
        let properties: TableProperties =
            raw.into_iter().map(|raw| (property.key(), raw)).collect();

        // WHEN: the consumer requests the effective value without an optional fallback.
        let actual = properties.get_effective(property);

        // THEN: valid values resolve, while missing and malformed values stay errors.
        match expected {
            Ok(expected) => assert_eq!(actual.unwrap(), expected),
            Err(message) => {
                let error = actual.unwrap_err();
                assert!(error.to_string().contains(message), "{error}");
                assert!(error.to_string().contains(property.key()), "{error}");
            }
        }
        if raw.is_none() {
            assert!(!properties.contains_key(property.key()));
        }
    }

    #[test]
    fn owned_typed_default_does_not_parse_or_create_a_stored_entry() {
        static PROPERTY: TableProperty<String> = TableProperty::new(
            "custom.owned-default",
            || Some("typed value".to_owned()),
            |_| panic!("typed defaults must not invoke the raw-value parser"),
        );

        // GIVEN: no raw value is stored for a property with an owned typed default.
        let properties = TableProperties::default();
        assert_eq!(properties.get(&PROPERTY).unwrap(), None);

        // WHEN: the default is read through both fallback APIs.
        assert_eq!(
            properties.get_or_default(&PROPERTY).unwrap().as_deref(),
            Some("typed value")
        );
        assert_eq!(properties.get_effective(&PROPERTY).unwrap(), "typed value");

        // THEN: the constructor's value is returned without parsing or raw-map insertion.
        assert_eq!(properties.get_raw(PROPERTY.key()), None);
        assert!(properties.is_empty());
    }
}
