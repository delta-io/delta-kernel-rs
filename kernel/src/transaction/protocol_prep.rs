//! Protocol preparation shared by CREATE TABLE and UPDATE TABLE.
//!
//! Explicit `delta.feature.<name>=supported` signals are resolved by
//! [`resolve_feature_signal_batch`] against [`ALLOWED_DELTA_FEATURES`].

use std::collections::HashMap;

use crate::table_features::{SET_TABLE_FEATURE_SUPPORTED_VALUE, TableFeature};
use crate::table_properties::strip_table_feature_signal_prefix;
use crate::{KernelError, KernelResult};

/// Table features that `delta.feature.<name>=supported` may enable, on CREATE/UPDATE TABLE
///
/// Feature signals (`delta.feature.X=supported`) are validated against this list.
/// Only features in this list can be enabled via feature signals.
pub(crate) const ALLOWED_DELTA_FEATURES: &[TableFeature] = &[
    // DomainMetadata is required for clustering and other system domain operations
    TableFeature::DomainMetadata,
    // ColumnMapping enables column mapping (name/id mode)
    TableFeature::ColumnMapping,
    // InCommitTimestamp enables in-commit timestamps (writer-only)
    TableFeature::InCommitTimestamp,
    // VacuumProtocolCheck ensures consistent protocol checks during VACUUM
    TableFeature::VacuumProtocolCheck,
    // CatalogManaged enables catalog-managed table support
    TableFeature::CatalogManaged,
    // Note: Clustering is NOT included here. Users should not enable clustering via
    // `delta.feature.clustering = supported`. Instead, clustering is enabled by
    // specifying clustering columns via `with_data_layout()`.
    TableFeature::DeletionVectors,
    TableFeature::V2Checkpoint,
    // Simple protocol-only features: enabling these only updates the protocol action.
    // They can also be auto-enabled via their enablement properties (e.g. delta.appendOnly=true)
    // through `maybe_auto_enable_property_driven_features`.
    TableFeature::AppendOnly,
    TableFeature::ChangeDataFeed,
    TableFeature::TypeWidening,
    TableFeature::RowTracking,
    TableFeature::VariantType,
    TableFeature::VariantShredding,
    // Geospatial is auto-enabled by `maybe_enable_geospatial` when the schema has geometry or
    // geography columns. Allowing explicit `delta.feature.geospatial=supported` lets users
    // pre-enable the feature so a later geospatial column does not need a protocol upgrade.
    #[cfg(feature = "geo-type-in-dev")]
    TableFeature::GeospatialType,
    // Invariants is auto-enabled by `maybe_enable_invariants` when the schema has non-null
    // fields. Allowing explicit `delta.feature.invariants=supported` lets users pre-enable
    // the feature on an all-nullable table so a later ALTER TABLE ADD COLUMN NOT NULL does
    // not need a protocol upgrade.
    TableFeature::Invariants,
    // MaterializePartitionColumns keeps partition columns in the data files instead of
    // dropping them on write. There is no `delta.*` enablement property; the only opt-in at
    // create time is the explicit feature signal
    // `delta.feature.materializePartitionColumns=supported`.
    TableFeature::MaterializePartitionColumns,
    TableFeature::Collations,
    // IcebergCompatV2 is a writer-only feature that gates Iceberg V2 conversion compatibility.
    // Dependent features (ColumnMapping) are auto-added during create table.
    TableFeature::IcebergCompatV2,
    // IcebergCompatV3 is a writer-only feature that gates Iceberg V3 conversion compatibility.
    // Dependent features (ColumnMapping, RowTracking, DomainMetadata) are auto-added during
    // create table.
    TableFeature::IcebergCompatV3,
    #[cfg(feature = "adaptive-metadata-in-dev")]
    TableFeature::IcebergNativeV4Preview,
];

/// Maps the `delta.feature.*` entries of one property batch (one `with_table_properties` or
/// `with_table_properties_added` call) to the [`TableFeature`]s they name, keeping each entry's
/// original key and value for error messages.
///
/// Prefix and feature name match case-insensitively, so `DELTA.FEATURE.DeletionVectors` and
/// `delta.feature.deletionVectors` both map to [`TableFeature::DeletionVectors`]. Two entries that
/// map to the same feature in one batch are rejected, as are features outside
/// [`ALLOWED_DELTA_FEATURES`]. `operation` names the caller in rejection messages. Callers merge
/// batches in call order so a later batch wins, then check the merged values with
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
        let Some(feature) = ALLOWED_DELTA_FEATURES
            .iter()
            .find(|feature| feature.as_ref().eq_ignore_ascii_case(feature_name))
            .cloned()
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
) -> KernelResult<Vec<TableFeature>> {
    signals
        .into_iter()
        .map(|(feature, (key, value))| {
            if value == SET_TABLE_FEATURE_SUPPORTED_VALUE {
                Ok(feature)
            } else {
                Err(KernelError::generic(format!(
                    "Invalid value '{value}' for '{key}'. Only \
                     '{SET_TABLE_FEATURE_SUPPORTED_VALUE}' is allowed."
                )))
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::table_features::{SET_TABLE_FEATURE_SUPPORTED_VALUE, TableFeature};
    use crate::unit_test_utils::assert_result_error_with_message;

    #[rstest]
    #[case::wrong_value("delta.feature.deletionVectors", "enabled", "Only 'supported'")]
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
}
