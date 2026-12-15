//! Computes the protocol a CREATE TABLE or UPDATE TABLE transaction commits.
//!
//! A transaction's requested properties, feature signals (`delta.feature.<name>=supported`), and
//! schema can require protocol support the table does not have yet. This module adds that support
//! and checks the result before the transaction builds:
//! - Both CREATE TABLE and UPDATE TABLE resolve feature signals with
//!   [`resolve_feature_signal_batch`]. Each feature's `FeatureInfo` says whether it accepts a
//!   signal and how UPDATE TABLE treats it on an existing table.
//! - [`prepare_protocol_for_update`] takes an existing table's configuration before and after the
//!   requested changes and returns the configuration to commit. It adds features that the new
//!   properties and signals require, applies the metadata changes those features need, and rejects
//!   changes an existing table cannot take.

use std::collections::{HashMap, HashSet};

use strum::IntoEnumIterator as _;
use uuid::Uuid;

use crate::actions::{Metadata, Protocol};
use crate::schema::Schema;
use crate::schema::validation::validate_cdf_column_names;
use crate::table_configuration::TableConfiguration;
use crate::table_features::{
    ColumnMappingMode, ExistingTableUpgrade, FeatureRequirement, FeatureType,
    SET_TABLE_FEATURE_SUPPORTED_VALUE, TABLE_FEATURES_MIN_READER_VERSION,
    TABLE_FEATURES_MIN_WRITER_VERSION, TableFeature, add_feature_to_lists,
    auto_enable_property_driven_features, ensure_domain_metadata_dependency,
    schema_contains_timestamp_ntz, signal_accepting_features,
};
use crate::table_properties::{
    COLUMN_MAPPING_MODE, CheckpointPolicy, ENABLE_DELETION_VECTORS, ENABLE_ICEBERG_COMPAT_V1,
    ENABLE_ICEBERG_COMPAT_V2, ENABLE_ICEBERG_COMPAT_V3, ENABLE_ICEBERG_NATIVE_V4,
    ENABLE_IN_COMMIT_TIMESTAMPS, ENABLE_ROW_TRACKING, IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP,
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
        let Some(feature) = signal_accepting_features()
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

/// Returns `protocol` with `timestampNtz` added when `schema` has timestamp-without-timezone
/// columns, or `None` when no change is needed.
pub(crate) fn protocol_with_timestamp_ntz(
    protocol: &Protocol,
    schema: &Schema,
) -> KernelResult<Option<Protocol>> {
    if !schema_contains_timestamp_ntz(schema) {
        return Ok(None);
    }
    let (mut reader, mut writer) = supported_feature_lists(protocol);
    let (reader_len, writer_len) = (reader.len(), writer.len());
    add_feature_to_lists(
        TableFeature::TimestampWithoutTimezone,
        &mut reader,
        &mut writer,
    );
    if reader.len() == reader_len && writer.len() == writer_len {
        return Ok(None);
    }
    protocol_with_features(protocol, reader, writer).map(Some)
}

/// Result of preparing protocol (and possibly metadata) after an existing-table property update.
pub(crate) struct ProtocolPrepResult {
    pub table_config: TableConfiguration,
    pub should_emit_protocol: bool,
    /// True when protocol prep mutated metadata beyond the caller's prior property/schema changes.
    pub metadata_side_effects: bool,
}

/// Upgrades protocol (and applies metadata side effects) for property-driven feature enablement.
///
/// `before` is the table configuration prior to this transaction's property/schema changes.
/// `after` already includes those changes.
pub(crate) fn prepare_protocol_for_update(
    before: &TableConfiguration,
    after: TableConfiguration,
    feature_signals: &[TableFeature],
) -> Result<ProtocolPrepResult> {
    reject_existing_table_toggles(before, &after, feature_signals)?;

    let mut after_metadata = after.metadata().clone();
    let mut metadata_side_effects = false;

    metadata_side_effects |=
        apply_iceberg_compat_property_dependencies(&after, &mut after_metadata)?;
    metadata_side_effects |= apply_ict_disablement_cleanup(before, &mut after_metadata)?;
    metadata_side_effects |= apply_row_tracking_materialized_names(before, &mut after_metadata)?;

    // `after` may already carry protocol changes from schema evolution (timestampNtz), so the
    // change check compares against `before`. Features are only ever added below.
    let (mut after_reader_features, mut after_writer_features) =
        supported_feature_lists(after.protocol());
    let (before_reader_features, before_writer_features) =
        supported_feature_lists(before.protocol());
    let (before_reader_len, before_writer_len) =
        (before_reader_features.len(), before_writer_features.len());
    for feature in feature_signals {
        add_feature_to_lists(
            feature.clone(),
            &mut after_reader_features,
            &mut after_writer_features,
        );
    }
    if after_reader_features.contains(&TableFeature::CatalogManaged)
        || after_writer_features.contains(&TableFeature::CatalogManaged)
    {
        // ICT itself is added by the CatalogManaged feature requirement during dependency
        // expansion; its enablement is property-driven, so the property must be set here.
        match TableProperties::from(after_metadata.configuration().iter())
            .enable_in_commit_timestamps
        {
            Some(true) => {}
            Some(false) => {
                return Err(KernelError::generic(format!(
                    "Catalog-managed tables require '{ENABLE_IN_COMMIT_TIMESTAMPS}=true', \
                     but it was explicitly set to 'false'"
                ))
                .into());
            }
            None => {
                after_metadata =
                    after_metadata.with_configuration_entry(ENABLE_IN_COMMIT_TIMESTAMPS, "true");
                metadata_side_effects = true;
            }
        }
    }
    let after_table_properties = TableProperties::from(after_metadata.configuration().iter());

    auto_enable_property_driven_features(
        // Features that change how existing files are read or written are not added by their
        // properties here: a property stored on a table whose protocol lacks such a feature stays
        // dormant.
        TableFeature::iter().filter(|feature| {
            feature.info().existing_table_upgrade == ExistingTableUpgrade::Automatic
        }),
        &after_table_properties,
        &mut after_reader_features,
        &mut after_writer_features,
    );
    // Enabling shredding opts in to GA variantShredding, which PROTOCOL.md requires in both
    // feature lists. A table already on GA or the preview keeps its protocol unchanged, so clients
    // that only know the preview are not locked out.
    let variant_shredding_satisfied = [
        TableFeature::VariantShredding,
        TableFeature::VariantShreddingPreview,
    ]
    .iter()
    .any(|f| after_reader_features.contains(f) || after_writer_features.contains(f));
    if after_table_properties.enable_variant_shredding == Some(true) && !variant_shredding_satisfied
    {
        add_feature_to_lists(
            TableFeature::VariantShredding,
            &mut after_reader_features,
            &mut after_writer_features,
        );
    }
    // Clients that only know typeWidening-preview cannot read GA typeWidening, so a table already
    // on the preview keeps its protocol.
    let type_widening_preview_enabled = after_reader_features
        .contains(&TableFeature::TypeWideningPreview)
        || after_writer_features.contains(&TableFeature::TypeWideningPreview);
    if after_table_properties.enable_type_widening == Some(true) && !type_widening_preview_enabled {
        add_feature_to_lists(
            TableFeature::TypeWidening,
            &mut after_reader_features,
            &mut after_writer_features,
        );
    }
    maybe_enable_v2_checkpoint_for_policy(
        &after_table_properties,
        &mut after_reader_features,
        &mut after_writer_features,
    );
    expand_feature_dependencies(&mut after_reader_features, &mut after_writer_features);
    ensure_domain_metadata_dependency(&mut after_reader_features, &mut after_writer_features);

    let should_emit_protocol = after_reader_features.len() != before_reader_len
        || after_writer_features.len() != before_writer_len;
    let new_protocol = if should_emit_protocol {
        protocol_with_features(
            after.protocol(),
            after_reader_features,
            after_writer_features,
        )?
    } else {
        after.protocol().clone()
    };

    let table_config = if should_emit_protocol || metadata_side_effects {
        TableConfiguration::try_new(
            after_metadata,
            new_protocol,
            after.table_root().clone(),
            after.version(),
        )?
    } else {
        after
    };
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
/// tracking, IcebergCompatV1/V2/V3, or Iceberg writer compatibility, and changing the column
/// mapping mode. Compares properties, not feature state, because the protocol has not been
/// upgraded yet. Feature signals that would newly add row tracking or IcebergCompat to the protocol
/// are rejected too, so a signal cannot bypass the property checks.
fn reject_existing_table_toggles(
    before: &TableConfiguration,
    after: &TableConfiguration,
    feature_signals: &[TableFeature],
) -> KernelResult<()> {
    let (before_props, after_props) = (before.table_properties(), after.table_properties());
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

fn apply_ict_disablement_cleanup(
    before: &TableConfiguration,
    metadata: &mut Metadata,
) -> KernelResult<bool> {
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
        return Err(KernelError::generic(
            "Cannot disable inCommitTimestamp on a catalogManaged table",
        ));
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

/// Checks the property dependencies of the IcebergCompat and IcebergNativeV4 features and fills in
/// the properties IcebergNativeV4 requires. Returns true when `metadata` changed.
///
/// IcebergCompatV2/V3 are checked only when `table_config` enables them. Their support cannot
/// change on an existing table, so a property stored on a table whose protocol lacks the feature is
/// dormant and carries no writer requirements. IcebergNativeV4 is checked whenever its property is
/// set, because the property adds the feature to the protocol.
fn apply_iceberg_compat_property_dependencies(
    table_config: &TableConfiguration,
    metadata: &mut Metadata,
) -> KernelResult<bool> {
    let mut changed = false;
    if table_config.is_feature_enabled(&TableFeature::IcebergCompatV2) {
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
    if table_config.is_feature_enabled(&TableFeature::IcebergCompatV3) {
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
    if is_true(metadata, ENABLE_ICEBERG_NATIVE_V4) {
        require_column_mapping_mode(metadata, "id", "IcebergNativeV4")?;
        changed |=
            require_property_value(metadata, ENABLE_DELETION_VECTORS, "true", "IcebergNativeV4")?;
        changed |= require_property_value(
            metadata,
            ENABLE_IN_COMMIT_TIMESTAMPS,
            "true",
            "IcebergNativeV4",
        )?;
        require_true_property(metadata, ENABLE_ROW_TRACKING, "IcebergNativeV4")?;
        if is_true(metadata, ROW_TRACKING_SUSPENDED) {
            return Err(KernelError::generic(format!(
                "IcebergNativeV4 cannot be enabled while '{ROW_TRACKING_SUSPENDED}' is 'true'"
            )));
        }
        reject_true_properties(
            metadata,
            "IcebergNativeV4",
            &[
                ENABLE_ICEBERG_COMPAT_V1,
                ENABLE_ICEBERG_COMPAT_V2,
                ENABLE_ICEBERG_COMPAT_V3,
            ],
        )?;
    }
    Ok(changed)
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

/// Rejects a change to the support or enablement of a feature whose [`ExistingTableUpgrade`] is
/// [`Unsupported`](ExistingTableUpgrade::Unsupported), comparing the read and proposed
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
        let ExistingTableUpgrade::Unsupported { name } = feature.info().existing_table_upgrade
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

fn maybe_enable_v2_checkpoint_for_policy(
    table_properties: &TableProperties,
    reader_features: &mut Vec<TableFeature>,
    writer_features: &mut Vec<TableFeature>,
) {
    if table_properties.checkpoint_policy == Some(CheckpointPolicy::V2) {
        add_feature_to_lists(TableFeature::V2Checkpoint, reader_features, writer_features);
    }
}

fn expand_feature_dependencies(
    reader_features: &mut Vec<TableFeature>,
    writer_features: &mut Vec<TableFeature>,
) {
    loop {
        let before_reader = reader_features.len();
        let before_writer = writer_features.len();
        let snapshot: Vec<TableFeature> = reader_features
            .iter()
            .chain(writer_features.iter())
            .cloned()
            .collect();
        for feature in snapshot {
            for requirement in feature.info().feature_requirements {
                match requirement {
                    FeatureRequirement::Supported(dep) | FeatureRequirement::Enabled(dep) => {
                        add_feature_to_lists(dep.clone(), reader_features, writer_features);
                    }
                    FeatureRequirement::NotSupported(_)
                    | FeatureRequirement::NotEnabled(_)
                    | FeatureRequirement::Custom(_) => {}
                }
            }
        }
        if reader_features.len() == before_reader && writer_features.len() == before_writer {
            break;
        }
    }
}

/// Returns the reader and writer features `protocol` supports, as two lists that agree on
/// reader-writer features.
///
/// A legacy version implies a reader-writer feature only when both versions imply it, matching
/// Delta Spark's `implicitlySupportedFeatures`: `(1,5)` does not support `columnMapping`, and on
/// `(2,7)` the explicit `writerFeatures` decide. Explicit table-features lists are kept as written.
fn supported_feature_lists(protocol: &Protocol) -> (Vec<TableFeature>, Vec<TableFeature>) {
    let mut reader = protocol.supported_reader_features();
    let mut writer = protocol.supported_writer_features();
    if protocol.min_reader_version() < TABLE_FEATURES_MIN_READER_VERSION {
        reader.retain(|feature| writer.contains(feature));
    }
    if protocol.min_writer_version() < TABLE_FEATURES_MIN_WRITER_VERSION {
        writer.retain(|feature| {
            feature.feature_type() != FeatureType::ReaderWriter || reader.contains(feature)
        });
    }
    (reader, writer)
}

fn protocol_with_features(
    current: &Protocol,
    reader_features: Vec<TableFeature>,
    writer_features: Vec<TableFeature>,
) -> KernelResult<Protocol> {
    // Existing table-feature protocols keep unknown/custom features already present.
    let mut reader = reader_features;
    let mut writer = writer_features;
    if current.min_reader_version() == TABLE_FEATURES_MIN_READER_VERSION
        && let Some(existing) = current.reader_features()
    {
        for feature in existing {
            if !reader.contains(feature) {
                reader.push(feature.clone());
            }
        }
    }
    if current.min_writer_version() == TABLE_FEATURES_MIN_WRITER_VERSION
        && let Some(existing) = current.writer_features()
    {
        for feature in existing {
            if !writer.contains(feature) {
                writer.push(feature.clone());
            }
        }
    }
    // Writer-only enablement must not force a reader upgrade. When every reader feature is already
    // implied by the table's legacy reader version (for example `columnMapping` on reader v2),
    // keep that version and leave `readerFeatures` absent, so legacy reader clients are not
    // needlessly locked out (PROTOCOL.md: writer-only features do not raise reader requirements).
    // Promote to the table-features reader version only when a reader feature is newly required.
    let current_reader_version = current.min_reader_version();
    if current_reader_version < TABLE_FEATURES_MIN_READER_VERSION
        && reader
            .iter()
            .all(|f| f.is_valid_for_legacy_reader(current_reader_version))
    {
        return Protocol::try_new(
            current_reader_version,
            TABLE_FEATURES_MIN_WRITER_VERSION,
            None::<Vec<TableFeature>>,
            Some(writer),
        );
    }
    Protocol::try_new_modern(reader, writer)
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

/// Fills `key` with `required` when absent, and errors when it is set to a different value.
///
/// Column-mapping mode is excluded: existing tables cannot change mode, so callers must use
/// [`require_column_mapping_mode`] / [`require_column_mapping_mode_name_or_id`] instead.
fn require_property_value(
    metadata: &mut Metadata,
    key: &str,
    required: &str,
    feature_name: &str,
) -> KernelResult<bool> {
    match metadata.configuration().get(key).map(String::as_str) {
        None => {
            *metadata = metadata.clone().with_configuration_entry(key, required);
            Ok(true)
        }
        Some(value) if value == required => Ok(false),
        Some(other) => Err(KernelError::generic(format!(
            "{feature_name} requires '{key}' to be '{required}', got '{other}'"
        ))),
    }
}

fn require_column_mapping_mode(
    metadata: &Metadata,
    required: &str,
    feature_name: &str,
) -> KernelResult<()> {
    match metadata
        .configuration()
        .get(COLUMN_MAPPING_MODE)
        .map(String::as_str)
    {
        Some(value) if value == required => Ok(()),
        Some(other) => Err(KernelError::generic(format!(
            "{feature_name} requires '{COLUMN_MAPPING_MODE}' to be '{required}', got '{other}'"
        ))),
        None => Err(KernelError::generic(format!(
            "{feature_name} requires '{COLUMN_MAPPING_MODE}' to be '{required}'"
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
    use crate::schema::schema_ref;
    use crate::table_features::{SET_TABLE_FEATURE_SUPPORTED_VALUE, TableFeature};
    use crate::table_properties::{
        APPEND_ONLY, CHECKPOINT_POLICY, ENABLE_CHANGE_DATA_FEED, ENABLE_VARIANT_SHREDDING,
    };
    use crate::unit_test_utils::{
        MockProtocolBuilder, MockTableConfigurationBuilder, assert_result_error_with_message,
        test_schema_flat_with_column_mapping,
    };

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

    #[test]
    fn feature_signal_and_upgrade_rules_select_expected_features() {
        let signal: HashSet<TableFeature> = signal_accepting_features().collect();
        #[allow(unused_mut)]
        let mut expected_signal = HashSet::from([
            TableFeature::DomainMetadata,
            TableFeature::ColumnMapping,
            TableFeature::InCommitTimestamp,
            TableFeature::VacuumProtocolCheck,
            TableFeature::CatalogManaged,
            TableFeature::DeletionVectors,
            TableFeature::V2Checkpoint,
            TableFeature::AppendOnly,
            TableFeature::ChangeDataFeed,
            TableFeature::TypeWidening,
            TableFeature::RowTracking,
            TableFeature::VariantType,
            TableFeature::VariantShredding,
            TableFeature::TimestampWithoutTimezone,
            TableFeature::Invariants,
            TableFeature::MaterializePartitionColumns,
            TableFeature::Collations,
            TableFeature::IcebergCompatV2,
            TableFeature::IcebergCompatV3,
        ]);
        #[cfg(feature = "geo-type-in-dev")]
        expected_signal.insert(TableFeature::GeospatialType);
        #[cfg(feature = "adaptive-metadata-in-dev")]
        expected_signal.insert(TableFeature::IcebergNativeV4Preview);
        assert_eq!(signal, expected_signal);

        let features_with = |upgrade: fn(&ExistingTableUpgrade) -> bool| -> HashSet<TableFeature> {
            TableFeature::iter()
                .filter(|feature| upgrade(&feature.info().existing_table_upgrade))
                .collect()
        };
        assert_eq!(
            features_with(|upgrade| *upgrade == ExistingTableUpgrade::Automatic),
            HashSet::from([
                TableFeature::AppendOnly,
                TableFeature::ChangeDataFeed,
                TableFeature::DeletionVectors,
                TableFeature::InCommitTimestamp,
                TableFeature::IcebergNativeV4Preview,
            ])
        );
        assert_eq!(
            features_with(|upgrade| matches!(upgrade, ExistingTableUpgrade::Unsupported { .. })),
            HashSet::from([
                TableFeature::RowTracking,
                TableFeature::IcebergCompatV1,
                TableFeature::IcebergCompatV2,
                TableFeature::IcebergCompatV3,
            ])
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

    #[test]
    fn protocol_with_timestamp_ntz_is_noop_when_feature_already_present() {
        let protocol = MockProtocolBuilder::new()
            .with_features([TableFeature::TimestampWithoutTimezone])
            .build();
        let schema = schema_ref! { nullable "ts": TIMESTAMP_NTZ };
        let result = protocol_with_timestamp_ntz(&protocol, &schema).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn protocol_with_timestamp_ntz_returns_none_without_timestamp_ntz_columns() {
        let protocol = MockProtocolBuilder::new().build();
        let schema = schema_ref! { nullable "value": INTEGER };
        let result = protocol_with_timestamp_ntz(&protocol, &schema).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn protocol_with_timestamp_ntz_upgrades_legacy_protocol() {
        let protocol = MockProtocolBuilder::new().with_versions(1, 2).build();
        let schema = schema_ref! { nullable "ts": TIMESTAMP_NTZ };
        let upgraded = protocol_with_timestamp_ntz(&protocol, &schema)
            .unwrap()
            .expect("protocol should gain timestampNtz");
        assert!(
            upgraded
                .reader_features()
                .unwrap()
                .contains(&TableFeature::TimestampWithoutTimezone)
        );
        assert!(
            upgraded
                .writer_features()
                .unwrap()
                .contains(&TableFeature::TimestampWithoutTimezone)
        );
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
        let result = prepare_protocol_for_update(&before, before.clone(), &[])?;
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

        let result = prepare_protocol_for_update(&before, after, &[])?;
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
        let result = prepare_protocol_for_update(&before, before.clone(), &[])?;
        assert!(!result.should_emit_protocol);
        assert_eq!(result.table_config.protocol(), &protocol);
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
            prepare_protocol_for_update(&before, after, &[]),
            "reserved for Change Data Feed",
        );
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
            prepare_protocol_for_update(&before, before.clone(), &[TableFeature::ColumnMapping]),
            "Changing column mapping mode on an existing table is not supported",
        );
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
        let result = prepare_protocol_for_update(&before, after, &[])?;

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

        let result = prepare_protocol_for_update(&before, after, &[])?;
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
    #[case::native_v4_missing_mode(&[(ENABLE_ICEBERG_NATIVE_V4, "true")], "to be 'id'")]
    #[case::native_v4_wrong_mode(
        &[(ENABLE_ICEBERG_NATIVE_V4, "true"), (COLUMN_MAPPING_MODE, "name")],
        "got 'name'"
    )]
    #[case::native_v4_missing_row_tracking(
        &[
            (ENABLE_ICEBERG_NATIVE_V4, "true"),
            (COLUMN_MAPPING_MODE, "id"),
            (ENABLE_DELETION_VECTORS, "true"),
            (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
        ],
        "IcebergNativeV4 requires 'delta.enableRowTracking' to be 'true'"
    )]
    #[case::native_v4_row_tracking_suspended(
        &[
            (ENABLE_ICEBERG_NATIVE_V4, "true"),
            (COLUMN_MAPPING_MODE, "id"),
            (ENABLE_DELETION_VECTORS, "true"),
            (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
            (ENABLE_ROW_TRACKING, "true"),
            (ROW_TRACKING_SUSPENDED, "true"),
        ],
        "IcebergNativeV4 cannot be enabled while 'delta.rowTrackingSuspended' is 'true'"
    )]
    #[case::native_v4_dv_disabled(
        &[
            (ENABLE_ICEBERG_NATIVE_V4, "true"),
            (COLUMN_MAPPING_MODE, "id"),
            (ENABLE_DELETION_VECTORS, "false"),
            (ENABLE_ROW_TRACKING, "true"),
        ],
        "requires 'delta.enableDeletionVectors' to be 'true', got 'false'"
    )]
    fn apply_iceberg_compat_property_dependencies_rejects_invalid_metadata(
        #[case] props: &[(&str, &str)],
        #[case] expected: &str,
    ) {
        let table_config = iceberg_compat_config_with(props);
        let mut metadata = metadata_with(props);
        assert_result_error_with_message(
            apply_iceberg_compat_property_dependencies(&table_config, &mut metadata),
            expected,
        );
    }

    #[test]
    fn apply_iceberg_compat_property_dependencies_fills_native_v4_defaults() {
        let props = [
            (ENABLE_ICEBERG_NATIVE_V4, "true"),
            (COLUMN_MAPPING_MODE, "id"),
            (ENABLE_ROW_TRACKING, "true"),
        ];
        let table_config = iceberg_compat_config_with(&props);
        let mut metadata = metadata_with(&props);
        assert!(apply_iceberg_compat_property_dependencies(&table_config, &mut metadata).unwrap());
        assert_eq!(
            metadata
                .configuration()
                .get(ENABLE_DELETION_VECTORS)
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            metadata
                .configuration()
                .get(ENABLE_IN_COMMIT_TIMESTAMPS)
                .map(String::as_str),
            Some("true")
        );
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

        let result = prepare_protocol_for_update(&before, after, &[])?;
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

    // Writer v5 implies `checkConstraints`, which Kernel writes only with
    // `check-constraints-in-dev`, so these cases check the feature lists and protocol rebuild
    // rather than full protocol prep.
    #[rstest]
    #[case::column_mapping_legacy(
        2,
        &[TableFeature::ColumnMapping],
        &[TableFeature::ColumnMapping]
    )]
    #[case::writer_v5_without_reader_v2(1, &[], &[])]
    fn supported_feature_lists_keep_column_mapping_only_when_both_versions_imply_it(
        #[case] reader_version: i32,
        #[case] expected_reader: &[TableFeature],
        #[case] expected_writer_rw: &[TableFeature],
    ) {
        let protocol = Protocol::try_new(
            reader_version,
            5,
            None::<Vec<TableFeature>>,
            None::<Vec<TableFeature>>,
        )
        .unwrap();
        let (reader, writer) = supported_feature_lists(&protocol);
        assert_eq!(reader, expected_reader);
        let writer_rw: Vec<_> = writer
            .into_iter()
            .filter(|f| f.feature_type() == FeatureType::ReaderWriter)
            .collect();
        assert_eq!(writer_rw, expected_writer_rw);
    }

    #[rstest]
    #[case::writer_only_keeps_reader_v1(TableFeature::InCommitTimestamp, 1)]
    #[case::reader_writer_moves_to_table_features(
        TableFeature::DeletionVectors,
        TABLE_FEATURES_MIN_READER_VERSION
    )]
    fn protocol_with_features_on_writer_v5_without_reader_v2_has_no_orphaned_column_mapping(
        #[case] feature: TableFeature,
        #[case] expected_reader_version: i32,
    ) {
        let protocol =
            Protocol::try_new(1, 5, None::<Vec<TableFeature>>, None::<Vec<TableFeature>>).unwrap();
        let (mut reader, mut writer) = supported_feature_lists(&protocol);
        add_feature_to_lists(feature.clone(), &mut reader, &mut writer);

        let upgraded = protocol_with_features(&protocol, reader, writer).unwrap();
        assert_eq!(upgraded.min_reader_version(), expected_reader_version);
        let writer_features = upgraded.writer_features().unwrap();
        assert!(writer_features.contains(&feature));
        assert!(!writer_features.contains(&TableFeature::ColumnMapping));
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

        let result = prepare_protocol_for_update(&before, after, &[])?;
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

    #[test]
    fn supported_writer_features_returns_empty_for_unknown_writer_version() {
        // Writer version 8 is valid to construct but outside legacy (1..=6) and table-features (7).
        let protocol =
            Protocol::try_new(1, 8, None::<Vec<TableFeature>>, None::<Vec<TableFeature>>).unwrap();
        assert!(protocol.supported_writer_features().is_empty());
    }

    #[test]
    fn protocol_with_features_preserves_existing_features_absent_from_input_lists() {
        let current = MockProtocolBuilder::new()
            .with_features([TableFeature::DeletionVectors, TableFeature::AppendOnly])
            .build();
        // Pass incomplete lists so the merge path must re-add existing features.
        let merged = protocol_with_features(
            &current,
            vec![TableFeature::V2Checkpoint],
            vec![TableFeature::V2Checkpoint, TableFeature::ChangeDataFeed],
        )
        .unwrap();
        let readers = merged.reader_features().unwrap();
        let writers = merged.writer_features().unwrap();
        assert!(readers.contains(&TableFeature::DeletionVectors));
        assert!(writers.contains(&TableFeature::DeletionVectors));
        assert!(writers.contains(&TableFeature::AppendOnly));
        assert!(readers.contains(&TableFeature::V2Checkpoint));
        assert!(writers.contains(&TableFeature::V2Checkpoint));
        assert!(writers.contains(&TableFeature::ChangeDataFeed));
    }

    #[rstest]
    #[case::fills_missing_ict_property(None, Ok(Some("true")))]
    #[case::rejects_explicit_false(Some("false"), Err("explicitly set to 'false'"))]
    fn prepare_protocol_for_update_catalog_managed_requires_ict_property(
        #[case] ict_property: Option<&str>,
        #[case] expected: std::result::Result<Option<&str>, &str>,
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

        let result = prepare_protocol_for_update(&before, after, &[]);
        match expected {
            Ok(value) => {
                let result = result.unwrap();
                assert!(result.metadata_side_effects);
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
            Err(message) => assert_result_error_with_message(result, message),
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
        assert_result_error_with_message(
            require_column_mapping_mode(&metadata, "id", "IcebergNativeV4"),
            "got 'none'",
        );
        let empty = metadata_with(&[]);
        assert_result_error_with_message(
            require_column_mapping_mode_name_or_id(&empty, "IcebergCompatV2"),
            "to be 'name' or 'id'",
        );
        assert_result_error_with_message(
            require_column_mapping_mode(&empty, "id", "IcebergNativeV4"),
            "to be 'id'",
        );
    }
}
