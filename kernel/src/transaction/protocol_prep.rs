//! Computes the protocol a CREATE TABLE or UPDATE TABLE transaction commits.
//!
//! A transaction's requested properties, feature signals (`delta.feature.<name>=supported`), and
//! schema can require protocol support the table does not have yet. This module adds that support
//! and checks the result before the transaction builds:
//! - Both CREATE TABLE and UPDATE TABLE resolve feature signals with
//!   [`resolve_feature_signal_batch`]. Each feature's `FeatureInfo` says whether it accepts a
//!   signal and how UPDATE TABLE treats it on an existing table.
//! - [`prepare_protocol_for_update`] takes an existing table's configuration and the proposed
//!   metadata and schema, and returns the configuration to commit. [`select_feature_requests`]
//!   chooses the features the signals and the proposed metadata need, the shared
//!   [`expand_feature_dependencies`] adds their prerequisites, and
//!   [`Protocol::with_added_features`] adds the result to the protocol. It then applies the
//!   metadata changes those features need and rejects changes an existing table cannot take.

use std::collections::{HashMap, HashSet};

use strum::IntoEnumIterator as _;
use uuid::Uuid;

use crate::actions::{Metadata, Protocol};
use crate::schema::validation::validate_cdf_column_names;
use crate::schema::{Schema, SchemaRef};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{
    ColumnMappingMode, ExistingTableFeaturePolicy, FeatureLevel, SET_TABLE_FEATURE_SUPPORTED_VALUE,
    TableFeature, expand_feature_dependencies, features_accepting_signals,
};
use crate::table_properties::{
    COLUMN_MAPPING_MODE, ENABLE_DELETION_VECTORS, ENABLE_ICEBERG_COMPAT_V1,
    ENABLE_ICEBERG_COMPAT_V2, ENABLE_ICEBERG_COMPAT_V3, ENABLE_IN_COMMIT_TIMESTAMPS,
    ENABLE_ROW_TRACKING, IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP,
    IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
    MATERIALIZED_ROW_ID_COLUMN_NAME, ROW_TRACKING_SUSPENDED, TableProperties,
    UNIVERSAL_FORMAT_ENABLED_FORMATS, strip_table_feature_signal_prefix,
};
use crate::{DeltaError, KernelError, KernelResult, Result};

/// Maps the `delta.feature.*` entries of one property batch to the [`TableFeature`]s they name,
/// keeping each key and value for error messages.
///
/// Names match case-insensitively. Fails if a name is not a feature that accepts signals, or if
/// two entries in the batch name the same feature. `operation` appears in error messages.
/// Callers merge batches so a later batch wins, then check values with
/// [`validate_feature_signal_values`].
pub(crate) fn resolve_feature_signal_batch(
    signals: impl IntoIterator<Item = (String, String)>,
    operation: &str,
) -> KernelResult<HashMap<TableFeature, (String, String)>> {
    let mut resolved = HashMap::new();
    for (key, value) in signals {
        let Some(feature_name) = strip_table_feature_signal_prefix(&key) else {
            return Err(KernelError::internal_error(format!(
                "'{key}' is not a feature signal"
            )));
        };
        let Some(feature) = features_accepting_signals()
            .find(|feature| feature.as_ref().eq_ignore_ascii_case(feature_name))
        else {
            return Err(KernelError::generic(format!(
                "Enabling feature '{feature_name}' via '{key}' is not supported during {operation}"
            )));
        };
        if let Some((existing, _)) = resolved.insert(feature, (key.clone(), value)) {
            return Err(KernelError::generic(format!(
                "Conflicting spellings of feature signal '{existing}' and '{key}' in the same \
                 request"
            )));
        }
    }
    Ok(resolved)
}

/// Checks that every merged feature signal has the value `supported` and returns the features.
pub(crate) fn validate_feature_signal_values(
    signals: HashMap<TableFeature, (String, String)>,
) -> Result<Vec<TableFeature>> {
    signals
        .into_iter()
        .map(|(feature, (key, value))| {
            if value == SET_TABLE_FEATURE_SUPPORTED_VALUE {
                return Ok(feature);
            }
            // TODO(#3421): Remove the generic error following the migration.
            let source = KernelError::generic(format!(
                "Invalid value '{value}' for '{key}'. Only \
                 '{SET_TABLE_FEATURE_SUPPORTED_VALUE}' is allowed."
            ));
            Err(DeltaError::unsupported_feature_status(
                feature.as_ref(),
                &value,
                Some(Box::new(source)),
            )
            .into())
        })
        .collect()
}

/// Result of preparing protocol (and possibly metadata) after an existing-table property update.
pub(crate) struct ProtocolPrepResult {
    pub table_config: TableConfiguration,
    pub should_emit_protocol: bool,
    /// True when protocol prep mutated metadata beyond the caller's prior property/schema changes.
    pub metadata_side_effects: bool,
}

/// Returns the table configuration an UPDATE TABLE transaction commits.
///
/// `before` is the read table configuration. `metadata` and `schema` are the proposed metadata and
/// logical schema after this transaction's schema and property edits, and `feature_signals` are
/// the requested `delta.feature.*` signals. Adds the protocol support the signals and the proposed
/// metadata require, applies the metadata changes those features need, then validates the proposed
/// metadata, schema and protocol together and rejects changes an existing table cannot take.
pub(crate) fn prepare_protocol_for_update(
    before: &TableConfiguration,
    metadata: Metadata,
    schema: SchemaRef,
    feature_signals: &[TableFeature],
) -> Result<ProtocolPrepResult> {
    let proposed_properties = TableProperties::from(metadata.configuration().iter());
    reject_existing_table_toggles(before, &proposed_properties, feature_signals)?;

    let mut metadata = metadata;
    let mut metadata_side_effects = false;
    validate_iceberg_compat_property_dependencies(before, &metadata)?;
    metadata_side_effects |= apply_ict_disablement_cleanup(before, &mut metadata)?;
    metadata_side_effects |= apply_row_tracking_materialized_names(before, &mut metadata)?;
    metadata_side_effects |= apply_catalog_managed_ict_property(before, &mut metadata)?;

    let properties = TableProperties::from(metadata.configuration().iter());
    let requests = select_feature_requests(
        before.protocol(),
        &properties,
        &schema,
        feature_signals,
        FeatureSelection::UpdateTable,
    );
    let features = expand_feature_dependencies(requests);
    let protocol = before
        .protocol()
        .with_added_features(features.iter().map(|(feature, _)| feature))?;
    let should_emit_protocol = protocol != *before.protocol();

    let table_config =
        TableConfiguration::try_new_with_schema_and_protocol(before, metadata, schema, protocol)?;
    reject_column_mapping_mode_change(before, &table_config)?;
    reject_frozen_feature_changes(before, &table_config)?;
    reject_newly_enabled_hudi_uniform(before, &table_config)?;
    reject_cdf_reserved_columns(before, &table_config)?;
    validate_universal_format(&table_config)?;
    // Reject enablement that Kernel cannot write (for example IcebergCompatV1).
    table_config.ensure_write_supported()?;

    Ok(ProtocolPrepResult {
        table_config,
        should_emit_protocol,
        metadata_side_effects,
    })
}

/// The kind of transaction [`select_feature_requests`] selects features for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FeatureSelection {
    /// CREATE TABLE: `protocol` holds the features selected so far for the new table.
    CreateTable,
    /// UPDATE TABLE: `protocol` is the existing table's protocol, which may have data files.
    UpdateTable,
}

/// Selects the features a transaction must add to `protocol`, with the level each is requested
/// at. CREATE TABLE and UPDATE TABLE share these rules; pass the result to
/// [`expand_feature_dependencies`] to add prerequisites.
///
/// A feature signal requests support. Proposed properties or a proposed schema that require a
/// feature (see [`FeatureInfo::metadata_requires_feature`]) request it enabled, independently of
/// whether the feature accepts a signal. UPDATE TABLE adds two limits for existing tables:
/// - Metadata requests only features whose [`ExistingTableFeaturePolicy`] is `Automatic`. Other
///   required features are left out, so a stored property stays dormant, and validating the result
///   names what is missing.
/// - Features the protocol already supports are left out: their missing prerequisites are a
///   protocol error, not something to fill in. On CREATE TABLE the protocol holds only this
///   builder's selection, so its features stay in to have their prerequisites added.
///
/// [`FeatureInfo::metadata_requires_feature`]: crate::table_features::FeatureInfo::metadata_requires_feature
pub(crate) fn select_feature_requests(
    protocol: &Protocol,
    properties: &TableProperties,
    schema: &Schema,
    feature_signals: &[TableFeature],
    selection: FeatureSelection,
) -> Vec<(TableFeature, FeatureLevel)> {
    let existing_table = selection == FeatureSelection::UpdateTable;
    let signaled = feature_signals
        .iter()
        .map(|feature| (feature.clone(), FeatureLevel::Supported));
    let required = features_required_by_metadata(protocol, properties, schema)
        .into_iter()
        .filter(|feature| {
            !existing_table
                || feature.info().existing_table_policy == ExistingTableFeaturePolicy::Automatic
        })
        .map(|feature| (feature, FeatureLevel::Enabled));
    signaled
        .chain(required)
        .filter(|(feature, _)| !existing_table || !protocol.supports_feature(feature))
        .collect()
}

/// Returns the features `properties` and `schema` require, whether or not `protocol` supports
/// them or a transaction may add them (see [`FeatureInfo::metadata_requires_feature`]). `protocol`
/// only decides between preview and stable names.
///
/// [`FeatureInfo::metadata_requires_feature`]: crate::table_features::FeatureInfo::metadata_requires_feature
pub(crate) fn features_required_by_metadata(
    protocol: &Protocol,
    properties: &TableProperties,
    schema: &Schema,
) -> Vec<TableFeature> {
    TableFeature::iter()
        .filter(|feature| {
            feature
                .info()
                .metadata_requires_feature(protocol, properties, schema)
        })
        .collect()
}

/// Returns true when this commit newly enables ICT relative to `read_config`.
pub(crate) fn transaction_enables_ict(
    read_config: &TableConfiguration,
    effective_config: &TableConfiguration,
) -> bool {
    effective_config.is_feature_enabled(&TableFeature::InCommitTimestamp)
        && !read_config.is_feature_enabled(&TableFeature::InCommitTimestamp)
}

/// Stamps ICT enablement version/timestamp into metadata for a commit that newly enables ICT.
pub(crate) fn with_ict_enablement_info(
    metadata: Metadata,
    commit_version: crate::Version,
    in_commit_timestamp: i64,
) -> Metadata {
    metadata
        .with_configuration_entry(
            IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION,
            commit_version.to_string(),
        )
        .with_configuration_entry(
            IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP,
            in_commit_timestamp.to_string(),
        )
}

/// Rejects property transitions that Kernel cannot apply to an existing table: toggling row
/// tracking, IcebergCompatV1/V2/V3, IcebergNativeV4, or Iceberg writer compatibility, and changing
/// the column mapping mode. Compares properties, not feature state, because the protocol has not
/// been upgraded yet. Feature signals that would newly add row tracking or IcebergCompat to the
/// protocol are rejected too, so a signal cannot bypass the property checks.
fn reject_existing_table_toggles(
    before: &TableConfiguration,
    after_props: &TableProperties,
    feature_signals: &[TableFeature],
) -> KernelResult<()> {
    let before_props = before.table_properties();
    let toggled = |before: Option<bool>, after: Option<bool>| {
        before.unwrap_or(false) != after.unwrap_or(false)
    };
    let signal_newly_enables = |feature: &TableFeature| {
        feature_signals.contains(feature) && !before.is_feature_supported(feature)
    };
    // A feature signal must not bypass the property check by enabling the feature directly.
    if toggled(
        before_props.enable_row_tracking,
        after_props.enable_row_tracking,
    ) || signal_newly_enables(&TableFeature::RowTracking)
    {
        return Err(KernelError::unsupported(
            "Enabling or disabling row tracking on an existing table is not supported",
        ));
    }
    let before_mode = before_props
        .column_mapping_mode
        .unwrap_or(ColumnMappingMode::None);
    let after_mode = after_props
        .column_mapping_mode
        .unwrap_or(ColumnMappingMode::None);
    if before_mode != after_mode {
        return Err(KernelError::unsupported(
            "Changing column mapping mode on an existing table is not supported",
        ));
    }
    for (before_enabled, after_enabled, name, feature) in [
        (
            before_props.enable_iceberg_compat_v1,
            after_props.enable_iceberg_compat_v1,
            "IcebergCompatV1",
            TableFeature::IcebergCompatV1,
        ),
        (
            before_props.enable_iceberg_compat_v2,
            after_props.enable_iceberg_compat_v2,
            "IcebergCompatV2",
            TableFeature::IcebergCompatV2,
        ),
        (
            before_props.enable_iceberg_compat_v3,
            after_props.enable_iceberg_compat_v3,
            "IcebergCompatV3",
            TableFeature::IcebergCompatV3,
        ),
        (
            before_props.enable_iceberg_native_v4,
            after_props.enable_iceberg_native_v4,
            "IcebergNativeV4",
            TableFeature::IcebergNativeV4Preview,
        ),
    ] {
        if toggled(before_enabled, after_enabled) || signal_newly_enables(&feature) {
            return Err(KernelError::unsupported(format!(
                "Enabling or disabling {name} on an existing table is not supported"
            )));
        }
    }
    if toggled(
        before_props.enable_iceberg_writer_compat_v1,
        after_props.enable_iceberg_writer_compat_v1,
    ) || toggled(
        before_props.enable_iceberg_writer_compat_v3,
        after_props.enable_iceberg_writer_compat_v3,
    ) {
        return Err(KernelError::unsupported(
            "Enabling or disabling Iceberg writer compatibility on an existing table is not supported",
        ));
    }
    Ok(())
}

/// Rejects newly enabling the `hudi` UniForm format on an existing table.
///
/// Spark gates Hudi UniForm on checks Kernel does not implement yet (no deletion vectors; no
/// NullType, Byte, Short, TimestampNTZ or geospatial columns), so Kernel could otherwise commit a
/// state Spark considers invalid. Tables that already have `hudi` keep working.
fn reject_newly_enabled_hudi_uniform(
    before: &TableConfiguration,
    after: &TableConfiguration,
) -> KernelResult<()> {
    let has_hudi = |config: &TableConfiguration| {
        config
            .metadata()
            .configuration()
            .get(UNIVERSAL_FORMAT_ENABLED_FORMATS)
            .is_some_and(|formats| formats.split(',').any(|f| f == "hudi"))
    };
    if has_hudi(after) && !has_hudi(before) {
        return Err(KernelError::unsupported(
            "Enabling 'hudi' universal format on an existing table is not supported yet",
        ));
    }
    Ok(())
}

/// Rejects CDF-reserved column names (`_change_type`, `_commit_version`, `_commit_timestamp`) in
/// the final schema when this transaction newly enables Change Data Feed. Without this check a
/// later `TableChanges` read fails on duplicate fields.
fn reject_cdf_reserved_columns(
    before: &TableConfiguration,
    after: &TableConfiguration,
) -> KernelResult<()> {
    let newly_enabled = after.is_feature_enabled(&TableFeature::ChangeDataFeed)
        && !before.is_feature_enabled(&TableFeature::ChangeDataFeed);
    if newly_enabled {
        validate_cdf_column_names(after.logical_schema().as_ref(), after.column_mapping_mode())?;
    }
    Ok(())
}

/// Mirrors Java's UniForm validation: when `delta.universalFormat.enabledFormats` is present,
/// at most one of IcebergCompatV2/V3 may be enabled, and the `iceberg` format needs one of them.
fn validate_universal_format(table_config: &TableConfiguration) -> KernelResult<()> {
    let Some(formats) = table_config
        .metadata()
        .configuration()
        .get(UNIVERSAL_FORMAT_ENABLED_FORMATS)
    else {
        return Ok(());
    };
    let props = table_config.table_properties();
    let compat_v2 = props.enable_iceberg_compat_v2 == Some(true);
    let compat_v3 = props.enable_iceberg_compat_v3 == Some(true);
    if compat_v2 && compat_v3 {
        return Err(KernelError::generic(format!(
            "'{}' and '{}' cannot be enabled at the same time.",
            ENABLE_ICEBERG_COMPAT_V2, ENABLE_ICEBERG_COMPAT_V3,
        )));
    }
    let iceberg_enabled = formats.split(',').any(|format| format == "iceberg");
    if iceberg_enabled && !compat_v2 && !compat_v3 {
        return Err(KernelError::generic(format!(
            "One of {} or {} must be set to \"true\" to enable iceberg uniform format.",
            ENABLE_ICEBERG_COMPAT_V2, ENABLE_ICEBERG_COMPAT_V3,
        )));
    }
    Ok(())
}

/// Fills `delta.enableInCommitTimestamps=true` on a catalog-managed table that does not set it,
/// and rejects an explicit `false`. Returns true when `metadata` changed.
fn apply_catalog_managed_ict_property(
    before: &TableConfiguration,
    metadata: &mut Metadata,
) -> Result<bool> {
    if !before.is_feature_supported(&TableFeature::CatalogManaged) {
        return Ok(false);
    }
    match TableProperties::from(metadata.configuration().iter()).enable_in_commit_timestamps {
        Some(true) => Ok(false),
        Some(false) => {
            let source = KernelError::generic(format!(
                "Catalog-managed tables require '{ENABLE_IN_COMMIT_TIMESTAMPS}=true', but it was \
                 explicitly set to 'false'"
            ));
            Err(
                DeltaError::cannot_modify_catalog_managed_dependencies(Some(Box::new(source)))
                    .into(),
            )
        }
        None => {
            *metadata = metadata
                .clone()
                .with_configuration_entry(ENABLE_IN_COMMIT_TIMESTAMPS, "true");
            Ok(true)
        }
    }
}

fn apply_ict_disablement_cleanup(
    before: &TableConfiguration,
    metadata: &mut Metadata,
) -> Result<bool> {
    let was_enabled = before.is_feature_enabled(&TableFeature::InCommitTimestamp);
    let now_enabled = metadata
        .configuration()
        .get(ENABLE_IN_COMMIT_TIMESTAMPS)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    if !(was_enabled && !now_enabled) {
        return Ok(false);
    }
    if before.is_feature_supported(&TableFeature::CatalogManaged)
        || before.is_feature_supported(&TableFeature::CatalogOwnedPreview)
    {
        let source =
            KernelError::generic("Cannot disable inCommitTimestamp on a catalogManaged table");
        return Err(
            DeltaError::cannot_modify_catalog_managed_dependencies(Some(Box::new(source))).into(),
        );
    }
    *metadata = metadata.clone().with_configuration_keys_unset([
        IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION,
        IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP,
    ]);
    Ok(true)
}

fn apply_row_tracking_materialized_names(
    before: &TableConfiguration,
    metadata: &mut Metadata,
) -> KernelResult<bool> {
    // Row-tracking toggle is rejected above; only fill missing names when already enabled.
    if !before.is_feature_enabled(&TableFeature::RowTracking) {
        return Ok(false);
    }
    let config = metadata.configuration();
    let missing_id = !config.contains_key(MATERIALIZED_ROW_ID_COLUMN_NAME);
    let missing_version = !config.contains_key(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME);
    if !missing_id && !missing_version {
        return Ok(false);
    }
    let mut updated = metadata.clone();
    if missing_id {
        updated = updated.with_configuration_entry(
            MATERIALIZED_ROW_ID_COLUMN_NAME,
            format!("_row-id-col-{}", Uuid::new_v4()),
        );
    }
    if missing_version {
        updated = updated.with_configuration_entry(
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
            format!("_row-commit-version-col-{}", Uuid::new_v4()),
        );
    }
    *metadata = updated;
    Ok(true)
}

/// Checks the property dependencies of IcebergCompatV2 and IcebergCompatV3 in the proposed
/// `metadata`.
///
/// Each version is checked only when the read table supports it and the proposed metadata enables
/// it. Their support cannot change on an existing table, so a property stored on a table whose
/// protocol lacks the feature is dormant and carries no writer requirements.
fn validate_iceberg_compat_property_dependencies(
    before: &TableConfiguration,
    metadata: &Metadata,
) -> KernelResult<()> {
    if before.is_feature_supported(&TableFeature::IcebergCompatV2)
        && is_true(metadata, ENABLE_ICEBERG_COMPAT_V2)
    {
        require_column_mapping_mode_name_or_id(metadata, "IcebergCompatV2")?;
        reject_true_properties(
            metadata,
            "IcebergCompatV2",
            &[
                ENABLE_ICEBERG_COMPAT_V1,
                ENABLE_ICEBERG_COMPAT_V3,
                ENABLE_DELETION_VECTORS,
            ],
        )?;
    }
    if before.is_feature_supported(&TableFeature::IcebergCompatV3)
        && is_true(metadata, ENABLE_ICEBERG_COMPAT_V3)
    {
        require_column_mapping_mode_name_or_id(metadata, "IcebergCompatV3")?;
        require_true_property(metadata, ENABLE_ROW_TRACKING, "IcebergCompatV3")?;
        if is_true(metadata, ROW_TRACKING_SUSPENDED) {
            return Err(KernelError::generic(format!(
                "IcebergCompatV3 cannot be enabled while '{ROW_TRACKING_SUSPENDED}' is 'true'"
            )));
        }
        reject_true_properties(
            metadata,
            "IcebergCompatV3",
            &[ENABLE_ICEBERG_COMPAT_V1, ENABLE_ICEBERG_COMPAT_V2],
        )?;
    }
    Ok(())
}

/// Rejects any change to the effective column mapping mode. A stored mode is ignored while the
/// protocol does not support `columnMapping`, so the property checks alone would miss a protocol
/// change that activates a dormant mode and reinterprets existing physical names.
fn reject_column_mapping_mode_change(
    before: &TableConfiguration,
    after: &TableConfiguration,
) -> KernelResult<()> {
    if before.column_mapping_mode() == after.column_mapping_mode() {
        return Ok(());
    }
    Err(KernelError::unsupported(
        "Changing column mapping mode on an existing table is not supported",
    ))
}

/// Rejects a change to the support or enablement of a feature whose [`ExistingTableFeaturePolicy`]
/// is [`Unsupported`](ExistingTableFeaturePolicy::Unsupported), comparing the read and proposed
/// configurations.
///
/// The property and signal checks catch requested toggles. Comparing the resulting feature sets
/// also catches indirect changes, for example a protocol change that activates
/// `delta.enableRowTracking=true` stored on a table whose protocol lacks `rowTracking`, whose
/// existing files have no row IDs.
fn reject_frozen_feature_changes(
    before: &TableConfiguration,
    after: &TableConfiguration,
) -> KernelResult<()> {
    let support_changes: HashSet<TableFeature> = before
        .protocol()
        .supported_features()
        .symmetric_difference(&after.protocol().supported_features())
        .cloned()
        .collect();
    let enablement_changes: HashSet<TableFeature> = before
        .enabled_features()
        .symmetric_difference(&after.enabled_features())
        .cloned()
        .collect();
    // Iterate in declaration order so the reported feature does not depend on hash order.
    for feature in TableFeature::iter() {
        let ExistingTableFeaturePolicy::Unsupported { name } = feature.info().existing_table_policy
        else {
            continue;
        };
        if support_changes.contains(&feature) || enablement_changes.contains(&feature) {
            return Err(KernelError::unsupported(format!(
                "Enabling or disabling {name} on an existing table is not supported"
            )));
        }
    }
    Ok(())
}

fn is_true(metadata: &Metadata, key: &str) -> bool {
    metadata
        .configuration()
        .get(key)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

fn require_column_mapping_mode_name_or_id(
    metadata: &Metadata,
    feature_name: &str,
) -> KernelResult<()> {
    match metadata
        .configuration()
        .get(COLUMN_MAPPING_MODE)
        .map(String::as_str)
    {
        Some("name") | Some("id") => Ok(()),
        Some(other) => Err(KernelError::generic(format!(
            "{feature_name} requires '{COLUMN_MAPPING_MODE}' to be 'name' or 'id', got '{other}'"
        ))),
        None => Err(KernelError::generic(format!(
            "{feature_name} requires '{COLUMN_MAPPING_MODE}' to be 'name' or 'id'"
        ))),
    }
}

/// Row tracking cannot be enabled on an existing table, so dependents require it to already be on.
fn require_true_property(metadata: &Metadata, key: &str, feature_name: &str) -> KernelResult<()> {
    if is_true(metadata, key) {
        return Ok(());
    }
    Err(KernelError::generic(format!(
        "{feature_name} requires '{key}' to be 'true'"
    )))
}

fn reject_true_properties(
    metadata: &Metadata,
    feature_name: &str,
    keys: &[&str],
) -> KernelResult<()> {
    for key in keys {
        if is_true(metadata, key) {
            return Err(KernelError::generic(format!(
                "{feature_name} cannot be enabled together with '{key}'"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use rstest::rstest;

    use super::*;
    use crate::schema::{DataType, StructField, StructType, schema_ref};
    use crate::table_features::{
        SET_TABLE_FEATURE_SUPPORTED_VALUE, TABLE_FEATURES_MIN_READER_VERSION,
        TABLE_FEATURES_MIN_WRITER_VERSION, TableFeature,
    };
    use crate::table_properties::{
        APPEND_ONLY, CHECKPOINT_POLICY, ENABLE_CHANGE_DATA_FEED, ENABLE_TYPE_WIDENING,
        ENABLE_VARIANT_SHREDDING,
    };
    use crate::unit_test_utils::{
        MockProtocolBuilder, MockTableConfigurationBuilder, assert_result_error_with_message,
        test_schema_flat_with_column_mapping,
    };

    /// Runs protocol prep with the proposed metadata and schema taken from `after`.
    fn prepare(
        before: &TableConfiguration,
        after: TableConfiguration,
        feature_signals: &[TableFeature],
    ) -> Result<ProtocolPrepResult> {
        prepare_protocol_for_update(
            before,
            after.metadata().clone(),
            after.logical_schema(),
            feature_signals,
        )
    }

    /// A table configuration whose protocol supports IcebergCompatV2/V3 and that sets only the
    /// IcebergCompat flags among `props`, so a requested flag is active rather than dormant. The
    /// remaining properties go in the metadata under test, which may hold combinations
    /// `TableConfiguration` itself rejects.
    fn iceberg_compat_config_with(props: &[(&str, &str)]) -> TableConfiguration {
        MockTableConfigurationBuilder::new()
            .with_properties(
                props
                    .iter()
                    .filter(|(key, _)| {
                        [ENABLE_ICEBERG_COMPAT_V2, ENABLE_ICEBERG_COMPAT_V3].contains(key)
                    })
                    .copied(),
            )
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features(&[TableFeature::IcebergCompatV2, TableFeature::IcebergCompatV3])
                    .build(),
            )
            .build()
    }

    /// The features a `delta.feature.<name>=supported` signal may add to the protocol. Changing a
    /// feature's `accepts_feature_signal` fails the test below until this list changes too, so
    /// every change to which signals Kernel accepts is made on purpose.
    const FEATURES_ACCEPTING_SIGNALS: &[TableFeature] = &[
        TableFeature::AppendOnly,
        TableFeature::CatalogManaged,
        TableFeature::ChangeDataFeed,
        TableFeature::Collations,
        TableFeature::ColumnMapping,
        TableFeature::DeletionVectors,
        TableFeature::DomainMetadata,
        TableFeature::IcebergCompatV2,
        TableFeature::IcebergCompatV3,
        TableFeature::InCommitTimestamp,
        TableFeature::Invariants,
        TableFeature::MaterializePartitionColumns,
        TableFeature::RowTracking,
        TableFeature::TimestampWithoutTimezone,
        TableFeature::TypeWidening,
        TableFeature::V2Checkpoint,
        TableFeature::VacuumProtocolCheck,
        TableFeature::VariantShredding,
        TableFeature::VariantType,
        #[cfg(feature = "geo-type-in-dev")]
        TableFeature::GeospatialType,
        #[cfg(feature = "adaptive-metadata-in-dev")]
        TableFeature::IcebergNativeV4Preview,
    ];

    /// The features UPDATE TABLE adds automatically when the proposed metadata requires them.
    /// Changing a feature's `existing_table_policy` fails the test below until the matching list
    /// changes too.
    const AUTOMATIC_POLICY_FEATURES: &[TableFeature] = &[
        TableFeature::AppendOnly,
        TableFeature::ChangeDataFeed,
        TableFeature::DeletionVectors,
        TableFeature::InCommitTimestamp,
        TableFeature::TimestampWithoutTimezone,
        TableFeature::TypeWidening,
        TableFeature::V2Checkpoint,
        TableFeature::VariantShredding,
    ];

    /// The features whose support or enablement UPDATE TABLE never changes on an existing table.
    const UNSUPPORTED_POLICY_FEATURES: &[TableFeature] = &[
        TableFeature::IcebergCompatV1,
        TableFeature::IcebergCompatV2,
        TableFeature::IcebergCompatV3,
        TableFeature::IcebergNativeV4Preview,
        TableFeature::RowTracking,
    ];

    #[test]
    fn features_accepting_signals_match_the_expected_list() {
        let actual: HashSet<TableFeature> = features_accepting_signals().collect();
        let expected: HashSet<TableFeature> = FEATURES_ACCEPTING_SIGNALS.iter().cloned().collect();
        assert_eq!(
            actual, expected,
            "update FEATURES_ACCEPTING_SIGNALS when a feature's accepts_feature_signal changes"
        );
    }

    #[test]
    fn existing_table_policies_match_the_expected_lists() {
        let features_with =
            |upgrade: fn(&ExistingTableFeaturePolicy) -> bool| -> HashSet<TableFeature> {
                TableFeature::iter()
                    .filter(|feature| upgrade(&feature.info().existing_table_policy))
                    .collect()
            };
        let message = "update the expected lists when a feature's existing_table_policy changes";
        assert_eq!(
            features_with(|upgrade| *upgrade == ExistingTableFeaturePolicy::Automatic),
            AUTOMATIC_POLICY_FEATURES.iter().cloned().collect(),
            "{message}"
        );
        assert_eq!(
            features_with(|upgrade| matches!(
                upgrade,
                ExistingTableFeaturePolicy::Unsupported { .. }
            )),
            UNSUPPORTED_POLICY_FEATURES.iter().cloned().collect(),
            "{message}"
        );
    }

    fn metadata_with(props: &[(&str, &str)]) -> Metadata {
        Metadata::try_new(
            None,
            None,
            schema_ref! { nullable "value": INTEGER },
            vec![],
            0,
            props
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<HashMap<_, _>>(),
        )
        .unwrap()
    }

    #[rstest]
    #[case::wrong_value(
        "delta.feature.deletionVectors",
        "enabled",
        "table feature deletionVectors to be \"supported\", but got \"enabled\""
    )]
    #[case::unknown_feature(
        "delta.feature.notAFeature",
        SET_TABLE_FEATURE_SUPPORTED_VALUE,
        "Enabling feature"
    )]
    #[case::not_allowlisted(
        "delta.feature.identityColumns",
        SET_TABLE_FEATURE_SUPPORTED_VALUE,
        "during UPDATE TABLE"
    )]
    #[case::not_a_signal(ENABLE_DELETION_VECTORS, "true", "is not a feature signal")]
    fn feature_signal_resolution_rejects_invalid_inputs(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected: &str,
    ) {
        let result =
            resolve_feature_signal_batch([(key.to_string(), value.to_string())], "UPDATE TABLE")
                .map_err(crate::Error::from)
                .and_then(validate_feature_signal_values);
        assert_result_error_with_message(result, expected);
    }

    #[rstest]
    #[case::canonical("delta.feature.deletionVectors")]
    #[case::mixed_case("DELTA.FEATURE.DeletionVectors")]
    fn feature_signal_resolution_accepts_allowlisted_feature(#[case] key: &str) {
        let resolved = resolve_feature_signal_batch(
            [(
                key.to_string(),
                SET_TABLE_FEATURE_SUPPORTED_VALUE.to_string(),
            )],
            "UPDATE TABLE",
        )
        .unwrap();
        let features = validate_feature_signal_values(resolved).unwrap();
        assert_eq!(features, [TableFeature::DeletionVectors]);
    }

    #[test]
    fn feature_signal_resolution_rejects_conflicting_spellings_in_one_batch() {
        let result = resolve_feature_signal_batch(
            [
                (
                    "delta.feature.deletionVectors".to_string(),
                    "supported".to_string(),
                ),
                (
                    "DELTA.feature.deletionVectors".to_string(),
                    "supported".to_string(),
                ),
            ],
            "UPDATE TABLE",
        );
        assert_result_error_with_message(result, "Conflicting spellings of feature signal");
    }

    #[rstest]
    #[case::preview_present_keeps_protocol(&[TableFeature::TypeWideningPreview], false)]
    #[case::no_preview_adds_ga(&[], true)]
    fn prepare_protocol_for_update_type_widening_respects_preview(
        #[case] existing: &[TableFeature],
        #[case] expect_protocol_change: bool,
    ) -> Result<()> {
        let before = MockTableConfigurationBuilder::new()
            .with_properties([("delta.enableTypeWidening", "true")])
            .with_protocol(MockProtocolBuilder::new().with_features(existing).build())
            .build();
        let result = prepare(&before, before.clone(), &[])?;
        assert_eq!(result.should_emit_protocol, expect_protocol_change);
        assert_eq!(
            result
                .table_config
                .is_feature_supported(&TableFeature::TypeWidening),
            !existing.contains(&TableFeature::TypeWideningPreview),
        );
        Ok(())
    }

    #[rstest]
    #[case::cdf_on_reader_v1(
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        ENABLE_CHANGE_DATA_FEED,
        TableFeature::ChangeDataFeed
    )]
    #[case::ict_on_reader_v1(
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        ENABLE_IN_COMMIT_TIMESTAMPS,
        TableFeature::InCommitTimestamp
    )]
    #[case::ict_on_reader_v2_with_column_mapping(
        Protocol::try_new(2, 7, None::<Vec<TableFeature>>, Some([TableFeature::ColumnMapping]))
            .unwrap(),
        ENABLE_IN_COMMIT_TIMESTAMPS,
        TableFeature::InCommitTimestamp
    )]
    fn prepare_protocol_for_update_writer_only_feature_keeps_legacy_reader_version(
        #[case] protocol: Protocol,
        #[case] property: &str,
        #[case] feature: TableFeature,
    ) -> Result<()> {
        // Only the writer version moves to table features, so legacy reader clients still read.
        let reader_version = protocol.min_reader_version();
        let before = MockTableConfigurationBuilder::new()
            .with_protocol(protocol.clone())
            .build();
        let after = MockTableConfigurationBuilder::new()
            .with_properties([(property, "true")])
            .with_protocol(protocol)
            .build();

        let result = prepare(&before, after, &[])?;
        assert!(result.should_emit_protocol);

        let protocol = result.table_config.protocol();
        assert_eq!(protocol.min_reader_version(), reader_version);
        assert_eq!(
            protocol.min_writer_version(),
            TABLE_FEATURES_MIN_WRITER_VERSION
        );
        assert!(protocol.reader_features().is_none());
        assert!(protocol.writer_features().unwrap().contains(&feature));
        Ok(())
    }

    #[rstest]
    #[case::preview_with_ga_type(&[TableFeature::VariantType, TableFeature::VariantShreddingPreview])]
    #[case::preview_only(&[TableFeature::VariantTypePreview, TableFeature::VariantShreddingPreview])]
    #[case::ga_already_present(&[TableFeature::VariantType, TableFeature::VariantShredding])]
    fn prepare_protocol_for_update_variant_shredding_keeps_existing_shredding_feature(
        #[case] features: &[TableFeature],
    ) -> Result<()> {
        // Clients that only know the preview must keep reading preview tables, so enabling
        // shredding on a table that already lists a shredding feature leaves the protocol alone.
        let protocol = MockProtocolBuilder::new().with_features(features).build();
        let before = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_VARIANT_SHREDDING, "true")])
            .with_protocol(protocol.clone())
            .build();
        let result = prepare(&before, before.clone(), &[])?;
        assert!(!result.should_emit_protocol);
        assert_eq!(result.table_config.protocol(), &protocol);
        Ok(())
    }

    #[rstest]
    #[case::type_widening_preview_unset(
        ENABLE_TYPE_WIDENING,
        None,
        &[TableFeature::TypeWideningPreview],
        TableFeature::TypeWideningPreview,
        TableFeature::TypeWidening
    )]
    #[case::type_widening_preview_false(
        ENABLE_TYPE_WIDENING,
        Some("false"),
        &[TableFeature::TypeWideningPreview],
        TableFeature::TypeWideningPreview,
        TableFeature::TypeWidening
    )]
    #[case::shredding_preview_with_ga_type_unset(
        ENABLE_VARIANT_SHREDDING,
        None,
        &[TableFeature::VariantType, TableFeature::VariantShreddingPreview],
        TableFeature::VariantShreddingPreview,
        TableFeature::VariantShredding
    )]
    #[case::shredding_preview_only_false(
        ENABLE_VARIANT_SHREDDING,
        Some("false"),
        &[TableFeature::VariantTypePreview, TableFeature::VariantShreddingPreview],
        TableFeature::VariantShreddingPreview,
        TableFeature::VariantShredding
    )]
    fn prepare_protocol_for_update_enables_a_preview_feature_without_changing_the_protocol(
        #[case] property: &str,
        #[case] stored: Option<&str>,
        #[case] features: &[TableFeature],
        #[case] preview: TableFeature,
        #[case] stable: TableFeature,
    ) -> Result<()> {
        // GIVEN: a protocol that lists only the preview name, with the feature disabled
        let protocol = MockProtocolBuilder::new().with_features(features).build();
        let before = MockTableConfigurationBuilder::new()
            .with_properties(stored.map(|value| (property, value)))
            .with_protocol(protocol.clone())
            .build();
        assert!(!before.is_feature_enabled(&preview));
        let after = MockTableConfigurationBuilder::new()
            .with_properties([(property, "true")])
            .with_protocol(protocol.clone())
            .build();

        // WHEN: UPDATE sets the enablement property to true
        let result = prepare(&before, after, &[])?;

        // THEN: the preview feature is enabled and the protocol, without the stable name, stays
        assert!(result.table_config.is_feature_enabled(&preview));
        assert!(!result.should_emit_protocol);
        assert_eq!(result.table_config.protocol(), &protocol);
        assert!(!result.table_config.is_feature_supported(&stable));
        Ok(())
    }

    #[test]
    fn prepare_protocol_for_update_rejects_cdf_reserved_column_when_newly_enabled() {
        let reserved_schema = schema_ref! { nullable "_change_type": STRING };
        let before = MockTableConfigurationBuilder::new()
            .with_schema(reserved_schema.clone())
            .build();
        let after = MockTableConfigurationBuilder::new()
            .with_schema(reserved_schema)
            .with_properties([(ENABLE_CHANGE_DATA_FEED, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::ChangeDataFeed])
                    .build(),
            )
            .build();
        assert_result_error_with_message(
            prepare(&before, after, &[]),
            "reserved for Change Data Feed",
        );
    }

    #[test]
    fn validate_universal_format_accepts_iceberg_with_one_compat_version() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_properties([
                (UNIVERSAL_FORMAT_ENABLED_FORMATS, "iceberg"),
                (ENABLE_ICEBERG_COMPAT_V2, "true"),
            ])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features([TableFeature::ColumnMapping])
                    .with_writer_features([
                        TableFeature::IcebergCompatV2,
                        TableFeature::ColumnMapping,
                    ])
                    .build(),
            )
            .build();
        validate_universal_format(&config).unwrap();
    }

    #[test]
    fn validate_universal_format_rejects_both_iceberg_compat_versions() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_properties([
                (UNIVERSAL_FORMAT_ENABLED_FORMATS, "iceberg"),
                (ENABLE_ICEBERG_COMPAT_V2, "true"),
                (ENABLE_ICEBERG_COMPAT_V3, "true"),
                (ENABLE_ROW_TRACKING, "true"),
            ])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features([TableFeature::ColumnMapping])
                    .with_writer_features([
                        TableFeature::IcebergCompatV2,
                        TableFeature::IcebergCompatV3,
                        TableFeature::ColumnMapping,
                        TableFeature::RowTracking,
                        TableFeature::DomainMetadata,
                    ])
                    .build(),
            )
            .build();
        assert_result_error_with_message(
            validate_universal_format(&config),
            "cannot be enabled at the same time",
        );
    }

    #[test]
    fn reject_column_mapping_mode_change_detects_effective_mode_change() {
        let before = MockTableConfigurationBuilder::new().build();
        let after = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::ColumnMapping])
                    .build(),
            )
            .build();
        assert_eq!(after.column_mapping_mode(), ColumnMappingMode::Name);
        assert_result_error_with_message(
            reject_column_mapping_mode_change(&before, &after),
            "Changing column mapping mode on an existing table is not supported",
        );
    }

    #[test]
    fn reject_column_mapping_mode_change_allows_unchanged_mode() {
        let before = MockTableConfigurationBuilder::new().build();
        reject_column_mapping_mode_change(&before, &before).unwrap();
    }

    #[test]
    fn prepare_protocol_for_update_rejects_column_mapping_signal_that_activates_dormant_mode() {
        // The stored mode and leftover annotations are ignored while the protocol lacks
        // `columnMapping`; a signal that adds the feature would reinterpret existing data.
        let protocol = MockProtocolBuilder::new().with_versions(1, 2).build();
        let before = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_properties([(COLUMN_MAPPING_MODE, "name")])
            .with_protocol(protocol)
            .build();
        assert_eq!(before.column_mapping_mode(), ColumnMappingMode::None);

        assert_result_error_with_message(
            prepare(&before, before.clone(), &[TableFeature::ColumnMapping]),
            "Changing column mapping mode on an existing table is not supported",
        );
    }

    #[rstest]
    // UPDATE requests enablement from metadata for automatic upgrades only: row tracking needs a
    // backfill and variantType needs a signal. appendOnly is already supported by writer version 2.
    #[case::update_table(
        FeatureSelection::UpdateTable,
        &[
            (TableFeature::ChangeDataFeed, FeatureLevel::Supported),
            (TableFeature::DeletionVectors, FeatureLevel::Enabled),
            (TableFeature::TimestampWithoutTimezone, FeatureLevel::Enabled),
        ]
    )]
    // CREATE requests every feature the metadata requires, including ones the protocol under
    // construction already lists.
    #[case::create_table(
        FeatureSelection::CreateTable,
        &[
            (TableFeature::ChangeDataFeed, FeatureLevel::Supported),
            (TableFeature::AppendOnly, FeatureLevel::Enabled),
            (TableFeature::Invariants, FeatureLevel::Enabled),
            (TableFeature::RowTracking, FeatureLevel::Enabled),
            (TableFeature::DeletionVectors, FeatureLevel::Enabled),
            (TableFeature::TimestampWithoutTimezone, FeatureLevel::Enabled),
            (TableFeature::VariantType, FeatureLevel::Enabled),
        ]
    )]
    fn select_feature_requests_follows_signals_and_metadata_requirements(
        #[case] selection: FeatureSelection,
        #[case] expected: &[(TableFeature, FeatureLevel)],
    ) {
        let protocol = MockProtocolBuilder::new().with_versions(1, 2).build();
        let properties = TableProperties::from(
            [
                (ENABLE_DELETION_VECTORS, "true"),
                (ENABLE_ROW_TRACKING, "true"),
                (APPEND_ONLY, "true"),
            ]
            .into_iter(),
        );
        // The non-null column requires invariants. Only CREATE requests it, because UPDATE never
        // adds invariants automatically.
        let schema = StructType::try_new([
            StructField::nullable("ntz", DataType::TIMESTAMP_NTZ),
            StructField::nullable("v", DataType::unshredded_variant()),
            StructField::not_null("id", DataType::INTEGER),
        ])
        .unwrap();
        let requests = select_feature_requests(
            &protocol,
            &properties,
            &schema,
            &[TableFeature::ChangeDataFeed],
            selection,
        );
        assert_eq!(requests, expected);
    }

    #[test]
    fn prepare_protocol_for_update_adds_support_for_stored_automatic_property_on_unrelated_update()
    -> Result<()> {
        // GIVEN: `delta.enableDeletionVectors=true` is stored on a table whose protocol lacks
        // `deletionVectors`, so deletion vectors are disabled
        let protocol = MockProtocolBuilder::new().with_versions(1, 2).build();
        let before = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_DELETION_VECTORS, "true")])
            .with_protocol(protocol.clone())
            .build();
        assert!(!before.is_feature_enabled(&TableFeature::DeletionVectors));
        let after = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_DELETION_VECTORS, "true"), ("user.key", "value")])
            .with_protocol(protocol)
            .build();

        // WHEN: an unrelated property is updated
        let result = prepare(&before, after, &[])?;

        // THEN: the proposed metadata requires deletion vectors, whose upgrade is automatic, so
        // the protocol gains support and deletion vectors become enabled
        assert!(result.should_emit_protocol);
        assert!(
            result
                .table_config
                .is_feature_enabled(&TableFeature::DeletionVectors)
        );
        Ok(())
    }

    #[rstest]
    #[case::row_tracking(ENABLE_ROW_TRACKING, TableFeature::RowTracking)]
    #[case::iceberg_compat_v2(ENABLE_ICEBERG_COMPAT_V2, TableFeature::IcebergCompatV2)]
    #[case::iceberg_compat_v3(ENABLE_ICEBERG_COMPAT_V3, TableFeature::IcebergCompatV3)]
    fn prepare_protocol_for_update_keeps_dormant_property_dormant_on_unrelated_update(
        #[case] property: &str,
        #[case] feature: TableFeature,
    ) -> Result<()> {
        // GIVEN: the property is stored on a table whose protocol lacks the feature, so it is
        // dormant and carries no writer requirements (here: no column mapping, no row tracking).
        let protocol = MockProtocolBuilder::new().with_versions(1, 2).build();
        let before = MockTableConfigurationBuilder::new()
            .with_properties([(property, "true")])
            .with_protocol(protocol.clone())
            .build();
        assert!(!before.is_feature_enabled(&feature));
        let after = MockTableConfigurationBuilder::new()
            .with_properties([(property, "true"), ("user.key", "value")])
            .with_protocol(protocol)
            .build();

        // WHEN: an unrelated property is updated
        let result = prepare(&before, after, &[])?;

        // THEN: the update succeeds, keeps the property, and leaves the protocol unchanged
        assert!(!result.should_emit_protocol);
        assert!(!result.metadata_side_effects);
        assert!(!result.table_config.is_feature_supported(&feature));
        assert_eq!(
            result.table_config.metadata().configuration().get(property),
            Some(&"true".to_string())
        );
        Ok(())
    }

    #[rstest]
    #[case::row_tracking(
        &[TableFeature::RowTracking, TableFeature::DomainMetadata],
        "row tracking"
    )]
    #[case::iceberg_compat_v2(&[TableFeature::IcebergCompatV2], "IcebergCompatV2")]
    fn reject_frozen_feature_changes_rejects_newly_supported_feature(
        #[case] features: &[TableFeature],
        #[case] name: &str,
    ) {
        let before = MockTableConfigurationBuilder::new().build();
        let after = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_features(features).build())
            .build();
        assert_result_error_with_message(
            reject_frozen_feature_changes(&before, &after),
            &format!("Enabling or disabling {name} on an existing table is not supported"),
        );
        reject_frozen_feature_changes(&after, &after).unwrap();
    }

    #[rstest]
    #[case::enabling(false, true)]
    #[case::disabling(true, false)]
    fn reject_frozen_feature_changes_rejects_enablement_change_of_supported_feature(
        #[case] enabled_before: bool,
        #[case] enabled_after: bool,
    ) {
        // GIVEN: a protocol that already supports row tracking, so only enablement differs
        let config = |enabled: bool| {
            MockTableConfigurationBuilder::new()
                .with_properties([(ENABLE_ROW_TRACKING, if enabled { "true" } else { "false" })])
                .with_protocol(
                    MockProtocolBuilder::new()
                        .with_features(&[TableFeature::RowTracking, TableFeature::DomainMetadata])
                        .build(),
                )
                .build()
        };
        let (before, after) = (config(enabled_before), config(enabled_after));
        assert_eq!(
            after
                .enabled_features()
                .contains(&TableFeature::RowTracking),
            enabled_after
        );

        // WHEN / THEN: the enablement change is rejected; keeping it is not
        assert_result_error_with_message(
            reject_frozen_feature_changes(&before, &after),
            "Enabling or disabling row tracking on an existing table is not supported",
        );
        reject_frozen_feature_changes(&before, &before).unwrap();
    }

    #[test]
    fn prepare_protocol_for_update_keeps_dormant_column_mapping_mode_dormant() -> Result<()> {
        // A stored mode is ignored while the protocol lacks `columnMapping`; an unrelated update
        // must not add the feature and activate the mode.
        let protocol = MockProtocolBuilder::new().with_versions(1, 2).build();
        let before = MockTableConfigurationBuilder::new()
            .with_properties([(COLUMN_MAPPING_MODE, "name")])
            .with_protocol(protocol.clone())
            .build();
        assert_eq!(before.column_mapping_mode(), ColumnMappingMode::None);
        let after = MockTableConfigurationBuilder::new()
            .with_properties([(COLUMN_MAPPING_MODE, "name"), ("user.key", "value")])
            .with_protocol(protocol)
            .build();

        let result = prepare(&before, after, &[])?;
        assert!(!result.should_emit_protocol);
        assert_eq!(
            result.table_config.column_mapping_mode(),
            ColumnMappingMode::None
        );
        assert!(
            !result
                .table_config
                .is_feature_supported(&TableFeature::ColumnMapping)
        );
        Ok(())
    }

    #[rstest]
    #[case::missing_mode(&[(ENABLE_ICEBERG_COMPAT_V2, "true")], "name' or 'id")]
    #[case::invalid_mode(
        &[(ENABLE_ICEBERG_COMPAT_V2, "true"), (COLUMN_MAPPING_MODE, "none")],
        "got 'none'"
    )]
    #[case::v3_missing_row_tracking(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (COLUMN_MAPPING_MODE, "name"),
        ],
        "requires 'delta.enableRowTracking' to be 'true'"
    )]
    #[case::v3_row_tracking_suspended(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (COLUMN_MAPPING_MODE, "name"),
            (ENABLE_ROW_TRACKING, "true"),
            (ROW_TRACKING_SUSPENDED, "true"),
        ],
        "cannot be enabled while 'delta.rowTrackingSuspended' is 'true'"
    )]
    #[case::v3_with_v1(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (COLUMN_MAPPING_MODE, "name"),
            (ENABLE_ROW_TRACKING, "true"),
            (ENABLE_ICEBERG_COMPAT_V1, "true"),
        ],
        "IcebergCompatV3 cannot be enabled together with 'delta.enableIcebergCompatV1'"
    )]
    fn validate_iceberg_compat_property_dependencies_rejects_invalid_metadata(
        #[case] props: &[(&str, &str)],
        #[case] expected: &str,
    ) {
        let table_config = iceberg_compat_config_with(props);
        let metadata = metadata_with(props);
        assert_result_error_with_message(
            validate_iceberg_compat_property_dependencies(&table_config, &metadata),
            expected,
        );
    }

    #[rstest]
    #[case::v2(&[(ENABLE_ICEBERG_COMPAT_V2, "true"), (COLUMN_MAPPING_MODE, "name")])]
    #[case::v3(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (COLUMN_MAPPING_MODE, "id"),
            (ENABLE_ROW_TRACKING, "true"),
        ]
    )]
    fn validate_iceberg_compat_property_dependencies_accepts_valid_metadata(
        #[case] props: &[(&str, &str)],
    ) {
        let table_config = iceberg_compat_config_with(props);
        validate_iceberg_compat_property_dependencies(&table_config, &metadata_with(props))
            .unwrap();
    }

    #[rstest]
    #[case::dv_on_reader_v1(
        Protocol::try_new(1, 2, None::<Vec<TableFeature>>, None::<Vec<TableFeature>>).unwrap(),
        ENABLE_DELETION_VECTORS,
        "true",
        &[TableFeature::DeletionVectors],
        &[TableFeature::AppendOnly, TableFeature::Invariants, TableFeature::DeletionVectors]
    )]
    #[case::v2_checkpoint_on_reader_v1(
        Protocol::try_new(1, 2, None::<Vec<TableFeature>>, None::<Vec<TableFeature>>).unwrap(),
        CHECKPOINT_POLICY,
        "v2",
        &[TableFeature::V2Checkpoint],
        &[TableFeature::AppendOnly, TableFeature::Invariants, TableFeature::V2Checkpoint]
    )]
    #[case::dv_on_reader_v2_with_explicit_writer_features(
        Protocol::try_new(2, 7, None::<Vec<TableFeature>>, Some([TableFeature::AppendOnly])).unwrap(),
        ENABLE_DELETION_VECTORS,
        "true",
        &[TableFeature::DeletionVectors],
        &[TableFeature::AppendOnly, TableFeature::DeletionVectors]
    )]
    fn prepare_protocol_for_update_upgrades_legacy_protocol_to_consistent_feature_lists(
        #[case] protocol: Protocol,
        #[case] property: &str,
        #[case] value: &str,
        #[case] expected_reader: &[TableFeature],
        #[case] expected_writer: &[TableFeature],
    ) -> Result<()> {
        let before = MockTableConfigurationBuilder::new()
            .with_protocol(protocol.clone())
            .build();
        let after = MockTableConfigurationBuilder::new()
            .with_properties([(property, value)])
            .with_protocol(protocol)
            .build();

        let result = prepare(&before, after, &[])?;
        assert!(result.should_emit_protocol);

        let protocol = result.table_config.protocol();
        assert_eq!(
            protocol.min_reader_version(),
            TABLE_FEATURES_MIN_READER_VERSION
        );
        assert_eq!(
            protocol.min_writer_version(),
            TABLE_FEATURES_MIN_WRITER_VERSION
        );
        let as_set = |features: &[TableFeature]| features.iter().cloned().collect::<HashSet<_>>();
        assert_eq!(
            as_set(protocol.reader_features().unwrap()),
            as_set(expected_reader)
        );
        assert_eq!(
            as_set(protocol.writer_features().unwrap()),
            as_set(expected_writer)
        );
        Ok(())
    }

    #[rstest]
    #[case::writer_v1_gains_append_only(1, true)]
    #[case::writer_v2_already_implies_append_only(2, false)]
    fn prepare_protocol_for_update_append_only_emits_protocol_only_when_missing(
        #[case] writer_version: i32,
        #[case] expect_protocol_change: bool,
    ) -> Result<()> {
        let protocol = Protocol::try_new(
            1,
            writer_version,
            None::<Vec<TableFeature>>,
            None::<Vec<TableFeature>>,
        )
        .unwrap();
        let before = MockTableConfigurationBuilder::new()
            .with_protocol(protocol.clone())
            .build();
        let after = MockTableConfigurationBuilder::new()
            .with_properties([(APPEND_ONLY, "true")])
            .with_protocol(protocol)
            .build();

        let result = prepare(&before, after, &[])?;
        assert_eq!(result.should_emit_protocol, expect_protocol_change);
        assert!(
            result
                .table_config
                .is_feature_enabled(&TableFeature::AppendOnly)
        );
        Ok(())
    }

    #[test]
    fn apply_row_tracking_materialized_names_fills_missing_entries() {
        let before = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_ROW_TRACKING, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::RowTracking, TableFeature::DomainMetadata])
                    .build(),
            )
            .build();
        assert!(before.is_feature_enabled(&TableFeature::RowTracking));

        let mut metadata = before.metadata().clone();
        assert!(
            !metadata
                .configuration()
                .contains_key(MATERIALIZED_ROW_ID_COLUMN_NAME)
        );
        assert!(
            !metadata
                .configuration()
                .contains_key(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME)
        );

        assert!(apply_row_tracking_materialized_names(&before, &mut metadata).unwrap());
        assert!(
            metadata
                .configuration()
                .get(MATERIALIZED_ROW_ID_COLUMN_NAME)
                .is_some_and(|v| v.starts_with("_row-id-col-"))
        );
        assert!(
            metadata
                .configuration()
                .get(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME)
                .is_some_and(|v| v.starts_with("_row-commit-version-col-"))
        );
    }

    #[test]
    fn apply_row_tracking_materialized_names_fills_only_missing_id() {
        let before = MockTableConfigurationBuilder::new()
            .with_properties([
                (ENABLE_ROW_TRACKING, "true"),
                (
                    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
                    "_existing-version",
                ),
            ])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::RowTracking, TableFeature::DomainMetadata])
                    .build(),
            )
            .build();
        let mut metadata = before.metadata().clone();
        assert!(apply_row_tracking_materialized_names(&before, &mut metadata).unwrap());
        assert!(
            metadata
                .configuration()
                .contains_key(MATERIALIZED_ROW_ID_COLUMN_NAME)
        );
        assert_eq!(
            metadata
                .configuration()
                .get(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME)
                .map(String::as_str),
            Some("_existing-version")
        );
    }

    #[test]
    fn apply_row_tracking_materialized_names_noop_when_row_tracking_disabled() {
        let before = MockTableConfigurationBuilder::new().build();
        let mut metadata = before.metadata().clone();
        assert!(!apply_row_tracking_materialized_names(&before, &mut metadata).unwrap());
    }

    #[rstest]
    #[case::fills_missing_ict_property(None, Ok((Some("true"), true)))]
    #[case::keeps_explicit_true(Some("true"), Ok((Some("true"), false)))]
    #[case::rejects_explicit_false(Some("false"), Err("explicitly set to 'false'"))]
    fn prepare_protocol_for_update_catalog_managed_requires_ict_property(
        #[case] ict_property: Option<&str>,
        #[case] expected: std::result::Result<(Option<&str>, bool), &str>,
    ) {
        let protocol = MockProtocolBuilder::new()
            .with_features([
                TableFeature::CatalogManaged,
                TableFeature::InCommitTimestamp,
            ])
            .build();
        let props: Vec<(&str, &str)> = ict_property
            .map(|value| (ENABLE_IN_COMMIT_TIMESTAMPS, value))
            .into_iter()
            .collect();
        let before = MockTableConfigurationBuilder::new()
            .with_properties(props.clone())
            .with_protocol(protocol.clone())
            .build();
        let after = MockTableConfigurationBuilder::new()
            .with_properties(props)
            .with_protocol(protocol)
            .build();

        let result = prepare(&before, after, &[]);
        match expected {
            Ok((value, side_effects)) => {
                let result = result.unwrap();
                assert_eq!(result.metadata_side_effects, side_effects);
                assert_eq!(
                    result
                        .table_config
                        .metadata()
                        .configuration()
                        .get(ENABLE_IN_COMMIT_TIMESTAMPS)
                        .map(String::as_str),
                    value
                );
            }
            Err(message) => {
                let Err(crate::Error::Delta(error)) = result else {
                    panic!("expected a Delta error")
                };
                assert_eq!(
                    error.name(),
                    "DELTA_CANNOT_MODIFY_CATALOG_MANAGED_DEPENDENCIES"
                );
                assert!(
                    std::error::Error::source(&error)
                        .unwrap()
                        .to_string()
                        .contains(message)
                );
            }
        }
    }

    #[test]
    fn with_ict_enablement_info_stamps_version_and_timestamp() {
        let stamped = with_ict_enablement_info(metadata_with(&[]), 7, 1_700_000_000_000);
        assert_eq!(
            stamped
                .configuration()
                .get(IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION)
                .map(String::as_str),
            Some("7")
        );
        assert_eq!(
            stamped
                .configuration()
                .get(IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP)
                .map(String::as_str),
            Some("1700000000000")
        );
    }

    #[test]
    fn transaction_enables_ict_requires_property_transition() {
        let without = MockTableConfigurationBuilder::new().build();
        let with_ict = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_IN_COMMIT_TIMESTAMPS, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::InCommitTimestamp])
                    .build(),
            )
            .build();
        assert!(transaction_enables_ict(&without, &with_ict));
        assert!(!transaction_enables_ict(&with_ict, &with_ict));
        assert!(!transaction_enables_ict(&without, &without));
    }

    #[test]
    fn require_true_property_and_column_mapping_helpers_error_directly() {
        let metadata = metadata_with(&[(COLUMN_MAPPING_MODE, "none")]);
        assert_result_error_with_message(
            require_true_property(&metadata, ENABLE_ROW_TRACKING, "IcebergCompatV3"),
            "requires 'delta.enableRowTracking' to be 'true'",
        );
        assert_result_error_with_message(
            require_column_mapping_mode_name_or_id(&metadata, "IcebergCompatV2"),
            "got 'none'",
        );
        let empty = metadata_with(&[]);
        assert_result_error_with_message(
            require_column_mapping_mode_name_or_id(&empty, "IcebergCompatV2"),
            "to be 'name' or 'id'",
        );
    }
}
