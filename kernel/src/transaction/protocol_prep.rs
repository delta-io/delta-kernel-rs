//! Computes the protocol changes a transaction's feature signals (`delta.feature.<name>=supported`)
//! request.
//!
//! CREATE TABLE resolves feature signals with [`resolve_feature_signal_batch`] and checks their
//! values with [`validate_feature_signal_values`]. Each feature's `FeatureInfo` says whether it
//! accepts a signal.

use std::collections::HashMap;

use crate::table_features::{
    SET_TABLE_FEATURE_SUPPORTED_VALUE, TableFeature, signal_accepting_features,
};
use crate::table_properties::strip_table_feature_signal_prefix;
use crate::{DeltaError, KernelError, KernelResult, Result};

/// Maps the `delta.feature.*` entries of one property batch (one `with_table_properties` call) to
/// the [`TableFeature`]s they name, keeping each entry's original key and value for error messages.
///
/// Prefix and feature name match case-insensitively, so `DELTA.FEATURE.DeletionVectors` and
/// `delta.feature.deletionVectors` both map to [`TableFeature::DeletionVectors`]. Two entries that
/// map to the same feature in one batch are rejected, as are features outside
/// [`signal_accepting_features`]. `operation` names the caller in rejection messages. Callers
/// merge batches in call order so a later batch wins, then check the merged values with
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

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use rstest::rstest;

    use super::*;
    use crate::unit_test_utils::assert_result_error_with_message;

    #[test]
    fn signal_accepting_features_match_expected_set() {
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
}
