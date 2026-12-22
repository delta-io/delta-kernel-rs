//! Shared registry of known `delta.*` table properties for CREATE and UPDATE.
//!
//! Both builders share authoring policy, case-insensitive key matching, and value validators.
//! The property catalog supplies canonical keys and retention defaults; this registry determines
//! which values each builder can set. Feature signals (`delta.feature.*`) are handled by
//! create-table separately and are rejected on update.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

use super::catalog::*;
use super::collection::TableProperties;
use super::definition::{TableProperty, parse_retention_interval};
use super::interval::{ParseIntervalError, parse_interval};
use super::{
    DELETED_FILE_RETENTION_DURATION, DELTA_PROPERTY_PREFIX, LOG_RETENTION_DURATION,
    strip_check_constraint_prefix,
};
use crate::table_features::SET_TABLE_FEATURE_SUPPORTED_PREFIX;
use crate::{KernelError, KernelResult};

#[derive(Debug)]
enum InvalidPropertyError {
    InvalidValue,
    InvalidInterval(ParseIntervalError),
}

/// Checks the supplied property value.
type PropertyValidator = fn(&str) -> Result<(), InvalidPropertyError>;

impl From<ParseIntervalError> for InvalidPropertyError {
    fn from(value: ParseIntervalError) -> Self {
        Self::InvalidInterval(value)
    }
}

// Write validation discards the parsed value while sharing the typed definition's parser.
macro_rules! validated_property {
    ($access:ident, $property:ident) => {
        $access($property.key(), |value| {
            $property
                .parse(value)
                .map(|_| ())
                .map_err(|_| InvalidPropertyError::InvalidValue)
        })
    };
}

/// Determines which table builders may set a property and how they check the supplied value.
#[derive(Clone, Copy)]
enum PropertyAccess {
    /// Both the create-table and existing-table builders validate and accept this property.
    Editable(PropertyValidator),
    /// The create-table builder validates and accepts this property. An existing-table update
    /// would also need to prepare the protocol for the requested feature.
    CreateOnly(PropertyValidator),
    /// Known to kernel but not settable through property APIs. Either kernel owns the value (for
    /// example `delta.columnMapping.maxColumnId`, which kernel advances itself when columns are
    /// added) or kernel does not yet support the behavior the key controls (for example
    /// `delta.autoOptimize.autoCompact`).
    Recognized,
}

/// Definition of one recognized `delta.*` table property.
#[derive(Clone, Copy)]
struct TablePropertyDef {
    key: &'static str,
    access: PropertyAccess,
}

const fn editable(key: &'static str, validate: PropertyValidator) -> TablePropertyDef {
    TablePropertyDef {
        key,
        access: PropertyAccess::Editable(validate),
    }
}

const fn create_only(key: &'static str, validate: PropertyValidator) -> TablePropertyDef {
    TablePropertyDef {
        key,
        access: PropertyAccess::CreateOnly(validate),
    }
}

const fn recognized(key: &'static str) -> TablePropertyDef {
    TablePropertyDef {
        key,
        access: PropertyAccess::Recognized,
    }
}

const EDITABLE_CONFIG_PROPERTIES: &[TablePropertyDef] = &[
    validated_property!(editable, CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY),
    validated_property!(editable, CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY),
    validated_property!(editable, DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY),
    validated_property!(editable, DATA_SKIPPING_STATS_COLUMNS_PROPERTY),
    editable(LOG_RETENTION_DURATION_PROPERTY.key(), validate_interval),
    editable(
        DELETED_FILE_RETENTION_DURATION_PROPERTY.key(),
        validate_interval,
    ),
    validated_property!(editable, ENABLE_EXPIRED_LOG_CLEANUP_PROPERTY),
    validated_property!(editable, CHECKPOINT_INTERVAL_PROPERTY),
    validated_property!(editable, PARQUET_COMPRESSION_CODEC_PROPERTY),
    editable(
        SET_TRANSACTION_RETENTION_DURATION_PROPERTY.key(),
        validate_interval,
    ),
    editable(
        PARQUET_FORMAT_VERSION_PROPERTY.key(),
        validate_parquet_format_version,
    ),
];

/// Feature-enablement properties accepted on CREATE. UPDATE rejects them until protocol
/// preparation can upgrade the table.
const FEATURE_ENABLEMENT_PROPERTIES: &[TablePropertyDef] = &[
    validated_property!(create_only, APPEND_ONLY_PROPERTY),
    validated_property!(create_only, COLUMN_MAPPING_MODE_PROPERTY),
    validated_property!(create_only, ENABLE_CHANGE_DATA_FEED_PROPERTY),
    validated_property!(create_only, ENABLE_DELETION_VECTORS_PROPERTY),
    validated_property!(create_only, ENABLE_TYPE_WIDENING_PROPERTY),
    validated_property!(create_only, ENABLE_ICEBERG_COMPAT_V2_PROPERTY),
    validated_property!(create_only, ENABLE_ICEBERG_COMPAT_V3_PROPERTY),
    #[cfg(feature = "adaptive-metadata-in-dev")]
    validated_property!(create_only, ENABLE_ICEBERG_NATIVE_V4_PROPERTY),
    validated_property!(create_only, CHECKPOINT_POLICY_PROPERTY),
    validated_property!(create_only, ENABLE_ROW_TRACKING_PROPERTY),
    validated_property!(create_only, ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY),
    // Known enablement keys that CREATE does not accept today.
    recognized(ENABLE_ICEBERG_COMPAT_V1_PROPERTY.key()),
    #[cfg(not(feature = "adaptive-metadata-in-dev"))]
    recognized(ENABLE_ICEBERG_NATIVE_V4_PROPERTY.key()),
];

/// Kernel-managed keys. Writers must not set these directly.
const KERNEL_MANAGED_PROPERTIES: &[TablePropertyDef] = &[
    recognized(COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY.key()),
    recognized(MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY.key()),
    recognized(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY.key()),
    recognized(IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY.key()),
    recognized(IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY.key()),
    recognized(ROW_TRACKING_SUSPENDED_PROPERTY.key()),
];

const OTHER_RECOGNIZED_PROPERTIES: &[TablePropertyDef] = &[
    recognized(AUTO_COMPACT_PROPERTY.key()),
    recognized(OPTIMIZE_WRITE_PROPERTY.key()),
    recognized(ISOLATION_LEVEL_PROPERTY.key()),
    recognized(RANDOMIZE_FILE_PREFIXES_PROPERTY.key()),
    recognized(RANDOM_PREFIX_LENGTH_PROPERTY.key()),
    recognized(TARGET_FILE_SIZE_PROPERTY.key()),
    recognized(TUNE_FILE_SIZES_FOR_REWRITES_PROPERTY.key()),
];

/// All known `delta.*` properties, grouped by ownership.
const KNOWN_DELTA_PROPERTY_GROUPS: &[&[TablePropertyDef]] = &[
    EDITABLE_CONFIG_PROPERTIES,
    FEATURE_ENABLEMENT_PROPERTIES,
    KERNEL_MANAGED_PROPERTIES,
    OTHER_RECOGNIZED_PROPERTIES,
];

pub(crate) fn is_delta_property_key(key: &str) -> bool {
    key.get(..DELTA_PROPERTY_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(DELTA_PROPERTY_PREFIX))
}

/// Returns `true` when `key` is a `delta.feature.*` signal (case-insensitive prefix).
pub(crate) fn is_table_feature_signal_key(key: &str) -> bool {
    key.get(..SET_TABLE_FEATURE_SUPPORTED_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(SET_TABLE_FEATURE_SUPPORTED_PREFIX))
}

/// Strips a case-insensitive `delta.feature.` prefix, returning the feature name.
pub(crate) fn strip_table_feature_signal_prefix(key: &str) -> Option<&str> {
    is_table_feature_signal_key(key).then(|| &key[SET_TABLE_FEATURE_SUPPORTED_PREFIX.len()..])
}

/// Canonicalizes the keys of one batch of CREATE properties (one `with_table_properties` call)
/// without validating values.
///
/// Rejects keys CREATE may not set. Two entries for the same `delta.*` key (including exact
/// duplicates and case variants) are rejected. Duplicate non-`delta.*` keys keep the last value.
/// Callers merge batches in call order so a later batch overrides an earlier one for the same
/// canonical key, then check the merged result with [`validate_property_values_for_create`].
pub(crate) fn canonicalize_property_batch_for_create(
    batch: impl IntoIterator<Item = (String, String)>,
) -> KernelResult<HashMap<String, String>> {
    canonicalize_property_batch(batch, PropertySetOperation::Create)
}

/// UPDATE variant of [`canonicalize_property_batch_for_create`] for one
/// `with_table_properties_added` call.
pub(crate) fn canonicalize_property_batch_for_update(
    batch: impl IntoIterator<Item = (String, String)>,
) -> KernelResult<HashMap<String, String>> {
    canonicalize_property_batch(batch, PropertySetOperation::Update)
}

/// Resolves an editable UPDATE key without parsing a value.
pub(crate) fn canonicalize_property_key_for_update(key: String) -> KernelResult<String> {
    canonicalize_property_key(key, PropertySetOperation::Update)
}

/// Validates the values of merged, canonicalized CREATE properties.
pub(crate) fn validate_property_values_for_create(
    properties: &HashMap<String, String>,
) -> KernelResult<()> {
    validate_property_values(properties, PropertySetOperation::Create)
}

/// Validates the values of merged, canonicalized UPDATE properties.
pub(crate) fn validate_property_values_for_update(
    properties: &HashMap<String, String>,
) -> KernelResult<()> {
    validate_property_values(properties, PropertySetOperation::Update)
}

/// Rejects `table_properties` where log retention is shorter in whole milliseconds than
/// deleted-file retention, as in Delta Spark's
/// `validateTombstoneAndLogRetentionDurationCompatibility`.
///
/// Absent keys use the defaults (`interval 30 days` and `interval 1 week`).
/// Run after [`validate_property_values_for_create`].
pub(crate) fn validate_log_and_deleted_file_retention(
    table_properties: &HashMap<String, String>,
) -> KernelResult<()> {
    check_log_and_deleted_file_retention(table_properties, PropertySetOperation::Create)
}

/// UPDATE variant of [`validate_log_and_deleted_file_retention`] that checks the retention pair
/// resulting from applying additions and removals to `existing`.
///
/// Runs when the update changes either log or deleted-file retention. Unchanged values in the pair
/// may use syntax supported for stored intervals.
pub(crate) fn validate_retention_for_property_changes(
    existing: &TableProperties,
    validated_adds: &HashMap<String, String>,
    removals: &HashSet<String>,
) -> KernelResult<()> {
    let sets_log = validated_adds.contains_key(LOG_RETENTION_DURATION)
        || removals.contains(LOG_RETENTION_DURATION);
    let sets_deleted = validated_adds.contains_key(DELETED_FILE_RETENTION_DURATION)
        || removals.contains(DELETED_FILE_RETENTION_DURATION);
    if !sets_log && !sets_deleted {
        return Ok(());
    }

    let resulting = [LOG_RETENTION_DURATION, DELETED_FILE_RETENTION_DURATION]
        .into_iter()
        .filter_map(|key| {
            validated_adds
                .get(key)
                .map(String::as_str)
                .or_else(|| {
                    (!removals.contains(key))
                        .then(|| existing.get_raw(key))
                        .flatten()
                })
                .map(|value| (key.to_owned(), value.to_owned()))
        })
        .collect();
    check_log_and_deleted_file_retention(&resulting, PropertySetOperation::Update)
}

// === Helpers ===

#[derive(Clone, Copy)]
enum PropertySetOperation {
    Create,
    Update,
}

impl PropertySetOperation {
    /// Builds the error kind that matches the operation: generic for CREATE, invalid transaction
    /// state for an update of an existing table.
    fn error(self, message: String) -> KernelError {
        match self {
            Self::Create => KernelError::generic(message),
            Self::Update => KernelError::invalid_transaction_state(message),
        }
    }

    /// Error for a recognized `delta.*` key that this operation may not set.
    fn cannot_set(self, key: &str) -> KernelError {
        self.error(match self {
            Self::Create => {
                format!("Setting delta property '{key}' is not supported during CREATE TABLE")
            }
            Self::Update => format!("Cannot modify the table property '{key}'"),
        })
    }

    /// Preserves interval diagnostics so callers can identify parse failures without matching text.
    fn invalid_value(self, key: &str, value: &str, error: InvalidPropertyError) -> KernelError {
        if let InvalidPropertyError::InvalidInterval(source) = error {
            return ParseIntervalError::InvalidProperty {
                key: key.to_owned(),
                value: value.to_owned(),
                source: Box::new(source),
            }
            .into();
        }
        self.error(match self {
            Self::Create => format!("Invalid value '{value}' for '{key}'"),
            Self::Update => format!("Invalid value '{value}' for table property '{key}'"),
        })
    }
}

fn find_property_def(key: &str) -> Option<&'static TablePropertyDef> {
    KNOWN_DELTA_PROPERTY_GROUPS
        .iter()
        .flat_map(|group| group.iter())
        .find(|def| key.eq_ignore_ascii_case(def.key))
}

/// Resolves `key` to its canonical spelling, rejecting `delta.*` keys that `operation` may not set.
fn canonicalize_property_key(key: String, operation: PropertySetOperation) -> KernelResult<String> {
    if !is_delta_property_key(&key) {
        return Ok(key);
    }

    if strip_check_constraint_prefix(&key.to_ascii_lowercase()).is_some() {
        return Err(match operation {
            PropertySetOperation::Create => operation.error(format!(
                "Setting CHECK constraint property '{key}' is not supported during CREATE TABLE"
            )),
            PropertySetOperation::Update => operation.cannot_set(&key),
        });
    }

    if is_table_feature_signal_key(&key) {
        return Err(operation.error(match operation {
            PropertySetOperation::Create => {
                format!("Feature signal '{key}' must be handled before property normalization")
            }
            PropertySetOperation::Update => {
                format!("Protocol changes via '{key}' are not supported on existing tables")
            }
        }));
    }

    let Some(def) = find_property_def(&key) else {
        return Err(match operation {
            PropertySetOperation::Create => operation.cannot_set(&key),
            PropertySetOperation::Update => {
                operation.error(format!("Unknown configuration key '{key}'"))
            }
        });
    };

    property_validator(def, operation)
        .map(|_| def.key.to_string())
        .ok_or_else(|| operation.cannot_set(def.key))
}

/// Returns the value validator for `def` when `operation` may set it.
fn property_validator(
    def: &TablePropertyDef,
    operation: PropertySetOperation,
) -> Option<PropertyValidator> {
    match (operation, def.access) {
        (
            PropertySetOperation::Create,
            PropertyAccess::Editable(validate) | PropertyAccess::CreateOnly(validate),
        )
        | (PropertySetOperation::Update, PropertyAccess::Editable(validate)) => Some(validate),
        _ => None,
    }
}

/// Validates the value of an already canonical `key`. Non-`delta.*` keys accept any value.
fn validate_property_value(
    key: &str,
    value: &str,
    operation: PropertySetOperation,
) -> KernelResult<()> {
    if !is_delta_property_key(key) {
        return Ok(());
    }
    let validator = find_property_def(key)
        .and_then(|def| property_validator(def, operation))
        .ok_or_else(|| operation.cannot_set(key))?;
    validator(value).map_err(|error| operation.invalid_value(key, value, error))
}

fn validate_property_values(
    properties: &HashMap<String, String>,
    operation: PropertySetOperation,
) -> KernelResult<()> {
    properties
        .iter()
        .try_for_each(|(key, value)| validate_property_value(key, value, operation))
}

#[cfg(test)]
fn validate_and_normalize_property(
    key: impl Into<String>,
    value: impl Into<String>,
    operation: PropertySetOperation,
) -> KernelResult<(String, String)> {
    let key = canonicalize_property_key(key.into(), operation)?;
    let value = value.into();
    validate_property_value(&key, &value, operation)?;
    Ok((key, value))
}

/// Validates and normalizes a single property for CREATE TABLE.
///
/// Non-`delta.*` application properties pass through with their original key casing. Allowed
/// `delta.*` keys (config and feature-enablement) are rewritten to their canonical form and
/// value-validated. Unknown `delta.*` keys, kernel-managed keys, CHECK constraints, and malformed
/// values are rejected. Feature signals must be partitioned out before calling this.
#[cfg(test)]
fn validate_and_normalize_property_for_create(
    key: impl Into<String>,
    value: impl Into<String>,
) -> KernelResult<(String, String)> {
    validate_and_normalize_property(key, value, PropertySetOperation::Create)
}

/// Validates and normalizes a single property for an existing-table update.
///
/// Non-`delta.*` application properties pass through with their original key casing. Recognized
/// editable `delta.*` keys are rewritten to their canonical form and value-validated. Unknown
/// `delta.*` keys, non-editable keys, CHECK constraints, feature signals, and malformed values are
/// rejected.
#[cfg(test)]
fn validate_and_normalize_property_for_update(
    key: impl Into<String>,
    value: impl Into<String>,
) -> KernelResult<(String, String)> {
    validate_and_normalize_property(key, value, PropertySetOperation::Update)
}

fn canonicalize_property_batch(
    batch: impl IntoIterator<Item = (String, String)>,
    operation: PropertySetOperation,
) -> KernelResult<HashMap<String, String>> {
    let mut normalized = HashMap::new();
    for (key, value) in batch {
        let canonical = canonicalize_property_key(key, operation)?;
        if normalized.insert(canonical.clone(), value).is_some()
            && is_delta_property_key(&canonical)
        {
            return Err(operation.error(format!(
                "Conflicting spellings of table property '{canonical}' in the same request"
            )));
        }
    }
    Ok(normalized)
}

/// Checks that log retention is at least deleted-file retention, resolving absent keys to the
/// definition defaults. Errors are built for `operation`.
fn check_log_and_deleted_file_retention(
    table_properties: &HashMap<String, String>,
    operation: PropertySetOperation,
) -> KernelResult<()> {
    let (log_raw, log) = retention_or_default(
        table_properties,
        &LOG_RETENTION_DURATION_PROPERTY,
        operation,
    )?;
    let (deleted_raw, deleted) = retention_or_default(
        table_properties,
        &DELETED_FILE_RETENTION_DURATION_PROPERTY,
        operation,
    )?;

    if log.as_millis() < deleted.as_millis() {
        let log_label = retention_value_label(log_raw, log);
        let deleted_label = retention_value_label(deleted_raw, deleted);
        let message = if log_raw.is_some() {
            format!(
                "The table property {LOG_RETENTION_DURATION}({log_label}) needs to be greater than \
                 or equal to {DELETED_FILE_RETENTION_DURATION}({deleted_label})."
            )
        } else {
            format!(
                "The table property {DELETED_FILE_RETENTION_DURATION}({deleted_label}) needs to be \
                 less than or equal to {LOG_RETENTION_DURATION}({log_label})."
            )
        };
        return Err(operation.error(message));
    }
    Ok(())
}

fn retention_or_default<'a>(
    table_properties: &'a HashMap<String, String>,
    property: &TableProperty<Duration>,
    operation: PropertySetOperation,
) -> KernelResult<(Option<&'a str>, Duration)> {
    let Some(raw) = table_properties.get(property.key()).map(String::as_str) else {
        let duration = property.default_value().ok_or_else(|| {
            KernelError::internal_error(format!(
                "retention property '{}' has no default",
                property.key()
            ))
        })?;
        return Ok((None, duration));
    };
    let duration = parse_retention_interval(raw).map_err(|error| {
        operation.invalid_value(
            property.key(),
            raw,
            InvalidPropertyError::InvalidInterval(error),
        )
    })?;
    Ok((Some(raw), duration))
}

fn retention_value_label(raw: Option<&str>, value: Duration) -> Cow<'_, str> {
    raw.map(Cow::Borrowed)
        .unwrap_or_else(|| format!("{} seconds", value.as_secs()).into())
}

// Authored retention and Parquet settings use stricter grammars than stored values.
fn validate_interval(value: &str) -> Result<(), InvalidPropertyError> {
    parse_interval(value, false)
        .map(|_| ())
        .map_err(InvalidPropertyError::InvalidInterval)
}

fn validate_parquet_format_version(value: &str) -> Result<(), InvalidPropertyError> {
    if value == "1.0.0" {
        return Ok(());
    }
    let mut parts = value.split('.');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some("2"), Some(minor), Some(patch), None)
            if !minor.is_empty()
                && !patch.is_empty()
                && minor.chars().all(|c| c.is_ascii_digit())
                && patch.chars().all(|c| c.is_ascii_digit()) =>
        {
            Ok(())
        }
        _ => Err(InvalidPropertyError::InvalidValue),
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::super::*;
    use super::*;
    use crate::table_properties::SET_TRANSACTION_RETENTION_DURATION_PROPERTY;

    #[rstest]
    #[case::user_prop("app.owner", "kernel", "app.owner")]
    #[case::canonical("delta.checkpointInterval", "10", "delta.checkpointInterval")]
    #[case::case_insensitive("DELTA.checkpointInterval", "10", "delta.checkpointInterval")]
    #[case::stats_json(
        "DELTA.CHECKPOINT.WRITESTATSASJSON",
        "false",
        "delta.checkpoint.writeStatsAsJson"
    )]
    #[case::log_retention(
        "DELTA.LOGRETENTIONDURATION",
        "interval 30 days",
        "delta.logRetentionDuration"
    )]
    #[case::compression_codec(
        "delta.parquet.compression.codec",
        "zstd",
        "delta.parquet.compression.codec"
    )]
    #[case::stats_columns(
        "delta.dataSkippingStatsColumns",
        "a,b.c",
        "delta.dataSkippingStatsColumns"
    )]
    #[case::num_indexed_cols_all(
        "delta.dataSkippingNumIndexedCols",
        "-1",
        "delta.dataSkippingNumIndexedCols"
    )]
    #[case::set_transaction_retention(
        "delta.setTransactionRetentionDuration",
        "interval 1 days",
        "delta.setTransactionRetentionDuration"
    )]
    #[case::parquet_format_version_v1(
        "delta.parquet.format.version",
        "1.0.0",
        "delta.parquet.format.version"
    )]
    #[case::parquet_format_version_v2(
        "DELTA.parquet.format.version",
        "2.12.0",
        "delta.parquet.format.version"
    )]
    #[case::compound_interval(
        "delta.deletedFileRetentionDuration",
        "interval 7 days 24 hours",
        "delta.deletedFileRetentionDuration"
    )]
    fn update_accepts_editable_and_user_properties(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected_key: &str,
    ) {
        let (canonical, out_value) =
            validate_and_normalize_property_for_update(key, value).unwrap();
        assert_eq!(canonical, expected_key);
        assert_eq!(out_value, value);
    }

    #[rstest]
    #[case::user_prop("app.owner", "kernel", "app.owner")]
    #[case::case_insensitive("DELTA.checkpointInterval", "10", "delta.checkpointInterval")]
    #[case::stats_json(
        "DELTA.CHECKPOINT.WRITESTATSASJSON",
        "false",
        "delta.checkpoint.writeStatsAsJson"
    )]
    #[case::log_retention(
        "DELTA.LOGRETENTIONDURATION",
        "interval 30 days",
        "delta.logRetentionDuration"
    )]
    #[case::feature_enablement(
        "DELTA.enableDeletionVectors",
        "true",
        "delta.enableDeletionVectors"
    )]
    #[case::column_mapping("delta.columnMapping.mode", "id", "delta.columnMapping.mode")]
    #[case::checkpoint_policy("delta.checkpointPolicy", "v2", "delta.checkpointPolicy")]
    #[case::compound_interval(
        "delta.deletedFileRetentionDuration",
        "interval 7 days 24 hours",
        "delta.deletedFileRetentionDuration"
    )]
    fn create_accepts_allowed_and_user_properties(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected_key: &str,
    ) {
        let (canonical, out_value) =
            validate_and_normalize_property_for_create(key, value).unwrap();
        assert_eq!(canonical, expected_key);
        assert_eq!(out_value, value);
    }

    #[rstest]
    #[case::unknown("delta.unknownProperty", "true", "Unknown configuration key")]
    #[case::protocol_version("delta.minReaderVersion", "1", "Unknown configuration key")]
    #[case::not_editable("delta.appendOnly", "true", "Cannot modify the table property")]
    #[case::feature_enablement(
        "delta.enableChangeDataFeed",
        "true",
        "Cannot modify the table property"
    )]
    #[case::feature_signal(
        "delta.feature.deletionVectors",
        "supported",
        "Protocol changes via 'delta.feature.deletionVectors' are not supported on existing tables"
    )]
    #[case::feature_signal_case_insensitive(
        "DELTA.feature.rowTracking",
        "supported",
        "Protocol changes via 'DELTA.feature.rowTracking' are not supported on existing tables"
    )]
    #[case::constraint(
        "delta.constraints.positive_id",
        "id > 0",
        "Cannot modify the table property"
    )]
    #[case::invalid_bool(
        "delta.enableExpiredLogCleanup",
        "yes",
        "Invalid value 'yes' for table property"
    )]
    #[case::invalid_stats_json(
        "delta.checkpoint.writeStatsAsJson",
        "yes",
        "Invalid value 'yes' for table property 'delta.checkpoint.writeStatsAsJson'"
    )]
    #[case::nanosecond_log_retention(
        "delta.logRetentionDuration",
        "1000 nanoseconds",
        "Unknown interval unit 'nanoseconds'"
    )]
    #[case::invalid_interval(
        "delta.checkpointInterval",
        "not-a-number",
        "Invalid value 'not-a-number' for table property"
    )]
    #[case::trailing_interval_garbage(
        "delta.logRetentionDuration",
        "interval 7 days foo",
        "Invalid value 'interval 7 days foo' for table property"
    )]
    #[case::invalid_set_transaction_retention(
        "delta.setTransactionRetentionDuration",
        "not-an-interval",
        "Invalid value 'not-an-interval' for table property"
    )]
    #[case::invalid_parquet_format_version(
        "delta.parquet.format.version",
        "3.0.0",
        "Invalid value '3.0.0' for table property"
    )]
    #[case::invalid_compression_codec(
        "delta.parquet.compression.codec",
        "brotli",
        "Invalid value 'brotli' for table property"
    )]
    #[case::invalid_num_indexed_cols(
        "delta.dataSkippingNumIndexedCols",
        "many",
        "Invalid value 'many' for table property"
    )]
    fn update_rejects_unsupported_or_invalid(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected: &str,
    ) {
        let error = validate_and_normalize_property_for_update(key, value).unwrap_err();
        assert!(
            error.to_string().contains(expected),
            "error={error}, expected substring={expected}"
        );
    }

    #[rstest]
    #[case::unknown(
        "delta.unknownProperty",
        "true",
        "Setting delta property 'delta.unknownProperty' is not supported during CREATE TABLE"
    )]
    #[case::protocol_version(
        "delta.minWriterVersion",
        "2",
        "Setting delta property 'delta.minWriterVersion' is not supported during CREATE TABLE"
    )]
    #[case::kernel_managed(
        "delta.columnMapping.maxColumnId",
        "20",
        "Setting delta property 'delta.columnMapping.maxColumnId' is not supported during CREATE TABLE"
    )]
    #[case::invalid_bool("delta.enableDeletionVectors", "yes", "Invalid value 'yes' for")]
    #[case::invalid_stats_json(
        "delta.checkpoint.writeStatsAsJson",
        "yes",
        "Invalid value 'yes' for 'delta.checkpoint.writeStatsAsJson'"
    )]
    #[case::nanosecond_log_retention(
        "delta.logRetentionDuration",
        "1000 nanoseconds",
        "Unknown interval unit 'nanoseconds'"
    )]
    #[case::invalid_interval(
        "delta.checkpointInterval",
        "abc",
        "Invalid value 'abc' for 'delta.checkpointInterval'"
    )]
    #[case::constraint(
        "delta.constraints.positive_id",
        "id > 0",
        "Setting CHECK constraint property"
    )]
    #[case::column_mapping_mode(
        "delta.columnMapping.mode",
        "invalid",
        "Invalid value 'invalid' for 'delta.columnMapping.mode'"
    )]
    #[case::checkpoint_policy(
        "delta.checkpointPolicy",
        "invalid",
        "Invalid value 'invalid' for 'delta.checkpointPolicy'"
    )]
    #[case::compression_codec(
        "delta.parquet.compression.codec",
        "invalid",
        "Invalid value 'invalid' for 'delta.parquet.compression.codec'"
    )]
    #[case::parquet_version(
        "delta.parquet.format.version",
        "3.0.0",
        "Invalid value '3.0.0' for 'delta.parquet.format.version'"
    )]
    #[case::stats_columns(
        "delta.dataSkippingStatsColumns",
        "`unterminated",
        "Invalid value '`unterminated' for 'delta.dataSkippingStatsColumns'"
    )]
    fn create_rejects_unsupported_or_invalid(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected: &str,
    ) {
        let error = validate_and_normalize_property_for_create(key, value).unwrap_err();
        assert!(
            error.to_string().contains(expected),
            "error={error}, expected substring={expected}"
        );
    }

    #[test]
    fn create_and_update_agree_on_config_only_keys() {
        let mut editable: Vec<&str> = EDITABLE_CONFIG_PROPERTIES
            .iter()
            .map(|def| def.key)
            .collect();
        editable.sort_unstable();
        assert_eq!(
            editable,
            [
                "delta.checkpoint.writeStatsAsJson",
                "delta.checkpoint.writeStatsAsStruct",
                "delta.checkpointInterval",
                "delta.dataSkippingNumIndexedCols",
                "delta.dataSkippingStatsColumns",
                "delta.deletedFileRetentionDuration",
                "delta.enableExpiredLogCleanup",
                "delta.logRetentionDuration",
                "delta.parquet.compression.codec",
                "delta.parquet.format.version",
                "delta.setTransactionRetentionDuration",
            ]
        );

        for def in EDITABLE_CONFIG_PROPERTIES {
            assert!(matches!(def.access, PropertyAccess::Editable(_)));
            let (canonical, _) =
                validate_and_normalize_property_for_create(def.key, sample_value(def)).unwrap();
            assert_eq!(canonical, def.key);
            let (canonical, _) =
                validate_and_normalize_property_for_update(def.key, sample_value(def)).unwrap();
            assert_eq!(canonical, def.key);
        }
    }

    fn sample_value(def: &TablePropertyDef) -> &'static str {
        match def.key {
            PARQUET_FORMAT_VERSION => "1.0.0",
            PARQUET_COMPRESSION_CODEC => "zstd",
            DATA_SKIPPING_NUM_INDEXED_COLS => "-1",
            DATA_SKIPPING_STATS_COLUMNS => "a",
            LOG_RETENTION_DURATION
            | DELETED_FILE_RETENTION_DURATION
            | SET_TRANSACTION_RETENTION_DURATION => "interval 1 days",
            CHECKPOINT_INTERVAL => "10",
            _ => "true",
        }
    }

    #[test]
    fn update_rejects_every_non_editable_recognized_key() {
        let non_editable = FEATURE_ENABLEMENT_PROPERTIES
            .iter()
            .chain(KERNEL_MANAGED_PROPERTIES.iter())
            .chain(OTHER_RECOGNIZED_PROPERTIES.iter());

        for def in non_editable {
            for key in [def.key.to_string(), def.key.to_ascii_uppercase()] {
                let error = validate_and_normalize_property_for_update(&key, "true").unwrap_err();
                let message = error.to_string();
                assert!(
                    message.contains(&format!("Cannot modify the table property '{}'", def.key)),
                    "key={key}, error={message}"
                );
                assert!(
                    !message.contains("Unknown configuration key"),
                    "recognized key {key} must not be reported as unknown: {message}"
                );
            }
        }
    }

    #[test]
    fn required_retention_without_a_stored_value_or_default_reports_the_key() {
        // GIVEN: an absent retention property whose definition supplies no default.
        let properties = HashMap::new();
        let property = &SET_TRANSACTION_RETENTION_DURATION_PROPERTY;

        // WHEN: retention validation requires an effective value from that definition.
        let error =
            retention_or_default(&properties, property, PropertySetOperation::Create).unwrap_err();

        // THEN: a definition error identifies the missing property without panicking.
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::InternalError(message)
                    if message.contains(property.key()) && message.contains("has no default")
            ),
            "error={error}"
        );
    }

    #[test]
    fn retention_check_accepts_defaults_and_valid_pairs() {
        validate_log_and_deleted_file_retention(&HashMap::new()).unwrap();
        validate_log_and_deleted_file_retention(&HashMap::from([
            (
                LOG_RETENTION_DURATION.to_string(),
                "interval 30 days".to_string(),
            ),
            (
                DELETED_FILE_RETENTION_DURATION.to_string(),
                "interval 7 days".to_string(),
            ),
        ]))
        .unwrap();
    }

    #[test]
    fn create_validation_does_not_insert_absent_defaults() {
        let properties = canonicalize_property_batch_for_create(HashMap::new()).unwrap();
        validate_property_values_for_create(&properties).unwrap();
        validate_log_and_deleted_file_retention(&properties).unwrap();
        assert!(properties.is_empty());
    }

    #[rstest]
    #[case::same_millisecond("interval 1000 microseconds", "interval 1001 microseconds", true)]
    #[case::equal("interval 1001 microseconds", "interval 1001 microseconds", true)]
    #[case::longer("interval 1001 microseconds", "interval 1000 microseconds", true)]
    #[case::different_millisecond("999 microseconds", "1000 microseconds", false)]
    fn retention_ordering_compares_whole_milliseconds(
        #[case] log_retention: &str,
        #[case] deleted_file_retention: &str,
        #[case] accepted: bool,
    ) {
        let properties = HashMap::from([
            (LOG_RETENTION_DURATION.to_owned(), log_retention.to_owned()),
            (
                DELETED_FILE_RETENTION_DURATION.to_owned(),
                deleted_file_retention.to_owned(),
            ),
        ]);
        assert_eq!(
            validate_log_and_deleted_file_retention(&properties).is_ok(),
            accepted
        );
        assert_eq!(
            validate_retention_for_property_changes(
                &TableProperties::default(),
                &properties,
                &HashSet::new()
            )
            .is_ok(),
            accepted
        );
    }

    #[test]
    fn retention_check_rejects_deleted_longer_than_default_log() {
        let error = validate_log_and_deleted_file_retention(&HashMap::from([(
            DELETED_FILE_RETENTION_DURATION.to_string(),
            "interval 60 days".to_string(),
        )]))
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("needs to be less than or equal to"),
            "error={error}"
        );
    }

    #[test]
    fn update_retention_check_skips_when_no_retention_key_is_set() {
        let existing = TableProperties::from(HashMap::from([
            (LOG_RETENTION_DURATION.to_string(), "2 weeks".to_string()),
            (
                DELETED_FILE_RETENTION_DURATION.to_string(),
                "INTERVAL 30 DAYS".to_string(),
            ),
        ]));
        let adds = HashMap::from([("app.owner".to_string(), "kernel".to_string())]);
        validate_retention_for_property_changes(&existing, &adds, &HashSet::new()).unwrap();
    }

    #[rstest]
    #[case::remove_malformed_log("invalid", "interval 7 days", LOG_RETENTION_DURATION, true)]
    #[case::removing_log_exposes_invalid_partner(
        "invalid",
        "invalid",
        LOG_RETENTION_DURATION,
        false
    )]
    #[case::removing_log_violates_pair(
        "interval 90 days",
        "interval 60 days",
        LOG_RETENTION_DURATION,
        false
    )]
    #[case::remove_malformed_deleted(
        "interval 30 days",
        "invalid",
        DELETED_FILE_RETENTION_DURATION,
        true
    )]
    fn retention_check_uses_values_after_removal(
        #[case] log: &str,
        #[case] deleted: &str,
        #[case] removed: &str,
        #[case] accepted: bool,
    ) {
        let existing = TableProperties::from(HashMap::from([
            (LOG_RETENTION_DURATION.to_owned(), log.to_owned()),
            (
                DELETED_FILE_RETENTION_DURATION.to_owned(),
                deleted.to_owned(),
            ),
        ]));
        assert_eq!(
            validate_retention_for_property_changes(
                &existing,
                &HashMap::new(),
                &HashSet::from([removed.to_owned()]),
            )
            .is_ok(),
            accepted
        );
    }

    #[rstest]
    #[case::invalid_log(
        "two weeks",
        DELETED_FILE_RETENTION_DURATION,
        "interval 20 days",
        "Unable to parse 'two' as a number"
    )]
    #[case::invalid_deleted(
        "interval 60 days 1 month",
        LOG_RETENTION_DURATION,
        "interval 30 days",
        "Unsupported interval 'interval 60 days 1 month'"
    )]
    #[case::trailing_garbage(
        "interval 7 days foo",
        DELETED_FILE_RETENTION_DURATION,
        "interval 1 day",
        "Unable to parse 'foo' as a number"
    )]
    fn update_retention_check_rejects_unparseable_existing_untouched_side(
        #[case] existing_value: &str,
        #[case] key_being_set: &str,
        #[case] new_value: &str,
        #[case] reason: &str,
    ) {
        let existing_key = if key_being_set == LOG_RETENTION_DURATION {
            DELETED_FILE_RETENTION_DURATION
        } else {
            LOG_RETENTION_DURATION
        };
        let existing = TableProperties::from(HashMap::from([(
            existing_key.to_string(),
            existing_value.to_string(),
        )]));
        let adds = HashMap::from([(key_being_set.to_string(), new_value.to_string())]);
        let error =
            validate_retention_for_property_changes(&existing, &adds, &HashSet::new()).unwrap_err();
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::ParseIntervalError(ParseIntervalError::InvalidProperty {
                    key, value, source,
                }) if key == existing_key && value == existing_value && source.to_string() == reason
            ),
            "error={error}"
        );
    }

    #[test]
    fn batch_canonicalization_rejects_conflicting_delta_spellings_but_keeps_last_user_value() {
        for operation in [
            canonicalize_property_batch_for_create,
            canonicalize_property_batch_for_update,
        ] {
            let error = operation([
                ("DELTA.checkpointInterval".to_string(), "10".to_string()),
                ("delta.checkpointInterval".to_string(), "20".to_string()),
            ])
            .unwrap_err();
            assert!(
                error.to_string().contains("Conflicting spellings"),
                "error={error}"
            );

            let normalized = operation([
                ("app.owner".to_string(), "a".to_string()),
                ("app.owner".to_string(), "b".to_string()),
            ])
            .unwrap();
            assert_eq!(normalized["app.owner"], "b");
        }
    }

    #[test]
    fn update_retention_check_uses_existing_log_when_only_deleted_is_set() {
        let existing = TableProperties::from(HashMap::from([(
            LOG_RETENTION_DURATION.to_string(),
            "interval 3 days".to_string(),
        )]));
        let adds = HashMap::from([(
            DELETED_FILE_RETENTION_DURATION.to_string(),
            "interval 7 days".to_string(),
        )]);
        let error =
            validate_retention_for_property_changes(&existing, &adds, &HashSet::new()).unwrap_err();
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::InvalidTransactionState(message)
                if message.contains("needs to be greater than or equal to")
            ),
            "error={error}"
        );
    }

    #[rstest]
    #[case::short_log_against_default_deleted(&[], "interval 3 days", false)]
    #[case::long_log_against_default_deleted(&[], "interval 10 days", true)]
    #[case::short_log_against_stored_compound_deleted(
        &[(DELETED_FILE_RETENTION_DURATION, "interval 7 days 24 hours")],
        "interval 7 days",
        false
    )]
    #[case::equal_log_against_stored_compound_deleted(
        &[(DELETED_FILE_RETENTION_DURATION, "interval 7 days 24 hours")],
        "interval 8 days",
        true
    )]
    #[case::same_millisecond_as_stored_nanoseconds(
        &[(DELETED_FILE_RETENTION_DURATION, "interval 5 nanoseconds")], "0 seconds", true
    )]
    #[case::longer_than_stored_nanoseconds(
        &[(DELETED_FILE_RETENTION_DURATION, "interval 5 nanoseconds")], "1 microsecond", true
    )]
    #[case::replaces_prefixless_stored_log(
        &[(LOG_RETENTION_DURATION, "2 weeks")],
        "interval 30 days",
        true
    )]
    #[case::replaces_unparseable_stored_log(
        &[(LOG_RETENTION_DURATION, "two weeks")],
        "interval 30 days",
        true
    )]
    fn update_retention_check_when_setting_log_retention(
        #[case] existing: &[(&str, &str)],
        #[case] new_log_value: &str,
        #[case] expect_ok: bool,
    ) {
        let existing: TableProperties = existing
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        let adds = HashMap::from([(
            LOG_RETENTION_DURATION.to_string(),
            new_log_value.to_string(),
        )]);
        let result = validate_retention_for_property_changes(&existing, &adds, &HashSet::new());
        if expect_ok {
            result.unwrap();
        } else {
            let error = result.unwrap_err();
            let expected_deleted = existing
                .get_raw(DELETED_FILE_RETENTION_DURATION)
                .map(Cow::Borrowed)
                .unwrap_or_else(|| {
                    format!(
                        "{} seconds",
                        DELETED_FILE_RETENTION_DURATION_PROPERTY
                            .default_value()
                            .unwrap()
                            .as_secs()
                    )
                    .into()
                });
            if expected_deleted.contains("nanoseconds") {
                assert!(error.to_string().contains("nanoseconds"), "error={error}");
            } else {
                assert!(
                    matches!(
                        error.without_backtrace(),
                        KernelError::InvalidTransactionState(message)
                        if message.contains("needs to be greater than or equal to")
                            && message.contains(expected_deleted.as_ref())
                    ),
                    "error={error}"
                );
            }
        }
    }

    #[test]
    fn create_retention_check_uses_generic_error() {
        let error = validate_log_and_deleted_file_retention(&HashMap::from([
            (
                LOG_RETENTION_DURATION.to_string(),
                "interval 1 days".to_string(),
            ),
            (
                DELETED_FILE_RETENTION_DURATION.to_string(),
                "interval 7 days".to_string(),
            ),
        ]))
        .unwrap_err();
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::Generic(message)
                if message.contains("needs to be greater than or equal to")
            ),
            "error={error}"
        );
    }

    #[test]
    fn batch_canonicalization_defers_value_validation_to_merged_properties() {
        let batch = [("delta.checkpointInterval".to_string(), "abc".to_string())];
        let canonical = canonicalize_property_batch_for_create(batch.clone()).unwrap();
        assert_eq!(canonical["delta.checkpointInterval"], "abc");
        validate_property_values_for_create(&canonical).unwrap_err();
        let canonical = canonicalize_property_batch_for_update(batch).unwrap();
        validate_property_values_for_update(&canonical).unwrap_err();
    }
}
