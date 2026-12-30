//! Parses feature signals (`delta.feature.<name>=supported`) into the [`TableFeature`]s they
//! name and checks that each value is `supported`. Each feature's `FeatureInfo` says whether it
//! accepts a signal.

use std::collections::HashMap;

use crate::table_features::{
    SET_TABLE_FEATURE_SUPPORTED_VALUE, TableFeature, features_accepting_signals,
};
use crate::table_properties::strip_table_feature_signal_prefix;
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

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use rstest::rstest;

    use super::*;
    use crate::table_properties::ENABLE_DELETION_VECTORS;
    use crate::unit_test_utils::assert_result_error_with_message;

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

    #[test]
    fn features_accepting_signals_match_the_expected_list() {
        let actual: HashSet<TableFeature> = features_accepting_signals().collect();
        let expected: HashSet<TableFeature> = FEATURES_ACCEPTING_SIGNALS.iter().cloned().collect();
        assert_eq!(
            actual, expected,
            "update FEATURES_ACCEPTING_SIGNALS when a feature's accepts_feature_signal changes"
        );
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
}
