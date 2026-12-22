//! CRC file writing functionality.

use url::Url;

use super::{Crc, FileStatsState};
use crate::table_properties::ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY;
use crate::utils::require;
use crate::{Engine, KernelError, Result};

/// Serialize and write a CRC file to storage.
///
/// Serializes the [`Crc`] to JSON via serde and writes the raw bytes using the storage
/// handler. Returns the serialized byte count on success. Returns
/// [`KernelError::ChecksumWriteUnsupported`] if:
/// - `file_stats_state` is not `Complete` (only `Complete` CRCs have a well-defined on-disk
///   representation); or
/// - `delta.enableInCommitTimestamps` is `true` but `inCommitTimestampOpt` is absent.
///
/// Per the Delta protocol, writers MUST NOT overwrite existing CRC files, so this always
/// writes with `overwrite = false`. If the file already exists, returns
/// [`KernelError::FileAlreadyExists`] inside [`crate::Error::Kernel`].
pub(crate) fn try_write_crc_file(engine: &dyn Engine, path: &Url, crc: &Crc) -> Result<u64> {
    require!(
        crc.file_stats_state.is_complete(),
        KernelError::ChecksumWriteUnsupported(match &crc.file_stats_state {
            FileStatsState::Indeterminate {
                unsupported_operation: Some(operation),
            } =>
                format!("Cannot write CRC file incrementally: unsupported operation {operation:?}"),
            _ => "Cannot write CRC file with Indeterminate file stats".to_string(),
        })
        .into()
    );
    // If ICT is enabled, the CRC must carry an ICT value.
    let ict_enabled = crc
        .metadata
        .configuration()
        .get_effective(&ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY)?;
    let ict_value_present = crc.in_commit_timestamp_opt.is_some();
    require!(
        !ict_enabled || ict_value_present,
        KernelError::ChecksumWriteUnsupported(
            "Cannot write CRC file: In-Commit Timestamps enabled but inCommitTimestampOpt is absent"
                .to_string()
        ).into()
    );
    let data = serde_json::to_vec(crc).map_err(KernelError::from)?;
    let bytes_written = data.len() as u64;
    engine
        .storage_handler()
        .put(path, data.into(), false /* overwrite */)?;
    Ok(bytes_written)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::result::Result as StdResult;

    use rstest::rstest;

    use super::*;
    use crate::actions::{DomainMetadata, Metadata, Protocol, SetTransaction};
    use crate::crc::reader::try_read_crc_file;
    use crate::crc::{
        DomainMetadataState, FileSizeHistogram, FileStats, FileStatsState, SetTransactionState,
    };
    use crate::engine::sync::SyncEngine;
    use crate::metrics::SnapshotLoadMetricContext;
    use crate::path::{AsUrl, ParsedLogPath};
    use crate::table_features::TableFeature;
    use crate::table_properties::ENABLE_IN_COMMIT_TIMESTAMPS;
    use crate::unit_test_utils::assert_kernel_error;

    fn writer_test_env(version: u64) -> (SyncEngine, ParsedLogPath) {
        let engine = SyncEngine::in_memory();
        let table_root = Url::parse("memory:///test_table/").unwrap();
        let crc_path = ParsedLogPath::create_parsed_crc(&table_root, version);
        (engine, crc_path)
    }

    fn test_crc(ict_supported: bool, ict_enabled: bool) -> Crc {
        let mut writer_features = vec![
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ];
        if ict_supported {
            writer_features.push(TableFeature::InCommitTimestamp);
        }
        let protocol =
            Protocol::try_new_modern([TableFeature::ColumnMapping], writer_features).unwrap();
        let metadata = if ict_enabled {
            Metadata::default().with_configuration_entry(ENABLE_IN_COMMIT_TIMESTAMPS, "true")
        } else {
            Metadata::default()
        };
        // NOTE: Adding more entries here will break test_crc_serialized_json_content because
        // domain_metadata is backed by an unsorted HashMap. The serialized array order is
        // non-deterministic. If you need multiple entries, either make the test order-independent
        // (e.g. sort both sides by domain name) or switch to a BTreeMap.
        let domain_metadata = HashMap::from([(
            "delta.rowTracking".to_string(),
            DomainMetadata::new(
                "delta.rowTracking".to_string(),
                r#"{"rowIdHighWaterMark":1048576}"#.to_string(),
            ),
        )]);
        let ict = 1234567890;
        let app_id = "testAppId".to_string();
        let set_transactions =
            HashMap::from([(app_id.clone(), SetTransaction::new(app_id, 1, Some(ict)))]);
        // Build a histogram with 5 files totaling 1024 bytes, all in the first bin (< 8KB).
        let mut histogram = FileSizeHistogram::create_default();
        for size in [100, 200, 300, 150, 274] {
            histogram.insert(size).unwrap(); // 5 files, 1024 bytes total
        }
        Crc {
            file_stats_state: FileStatsState::Complete(FileStats {
                num_files: 5,
                table_size_bytes: 1024,
                file_size_histogram: Some(histogram),
            }),
            protocol,
            metadata,
            txn_id: None,
            in_commit_timestamp_opt: Some(ict),
            set_transaction_state: SetTransactionState::Complete(set_transactions),
            domain_metadata_state: DomainMetadataState::Complete(domain_metadata),
            ..Default::default()
        }
    }

    #[test]
    fn test_serde_round_trip() {
        let crc = test_crc(/* ict_supported */ true, /* ict_enabled */ true);
        let json_bytes = serde_json::to_vec(&crc).unwrap();
        let round_tripped = Crc::try_from_json_bytes(&json_bytes, crc.version).unwrap();

        assert_eq!(round_tripped, crc);
    }

    #[rstest]
    #[case(0)]
    #[case(7)]
    #[case(1_000_000)]
    fn test_write_then_read_crc_file_round_trips_version_from_filename(#[case] version: u64) {
        let (engine, crc_path) = writer_test_env(version);
        let mut crc = test_crc(/* ict_supported */ true, /* ict_enabled */ true);
        crc.version = version;

        try_write_crc_file(&engine, crc_path.location.as_url(), &crc).unwrap();

        let read_back =
            try_read_crc_file(&engine, &crc_path, &SnapshotLoadMetricContext::for_test()).unwrap();
        assert_eq!(read_back, crc);
        assert_eq!(read_back.version, version);
    }

    /// Verify JSON content produced by CRC serialization via serde_json::Value comparison.
    #[test]
    fn test_crc_serialized_json_content() {
        let crc = test_crc(/* ict_supported */ true, /* ict_enabled */ true);
        let actual: serde_json::Value = serde_json::to_value(&crc).unwrap();

        // Verify non-histogram fields match exactly.
        let actual_obj = actual.as_object().unwrap();
        let expected_non_hist = serde_json::json!({
            "tableSizeBytes": 1024,
            "numFiles": 5,
            "numMetadata": 1,
            "numProtocol": 1,
            "metadata": {
                "id": "",
                "name": null,
                "description": null,
                "format": {
                    "provider": "parquet",
                    "options": {}
                },
                "schemaString": "",
                "partitionColumns": [],
                "createdTime": null,
                "configuration": {
                    "delta.enableInCommitTimestamps": "true"
                }
            },
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["columnMapping"],
                "writerFeatures": [
                    "columnMapping",
                    "rowTracking",
                    "domainMetadata",
                    "inCommitTimestamp"
                ]
            },
            "inCommitTimestampOpt": 1234567890,
            "domainMetadata": [
                {
                    "domain": "delta.rowTracking",
                    "configuration": "{\"rowIdHighWaterMark\":1048576}",
                    "removed": false
                }
            ],
            "setTransactions": [
                {
                    "appId": "testAppId",
                    "version": 1,
                    "lastUpdated": 1234567890
                }
            ]
        });
        for (key, expected_val) in expected_non_hist.as_object().unwrap() {
            assert_eq!(
                actual_obj.get(key).unwrap(),
                expected_val,
                "Mismatch for key: {key}"
            );
        }

        // Verify the histogram is present with correct camelCase keys and values.
        let hist = actual_obj.get("fileSizeHistogram").unwrap();
        let boundaries = hist.get("sortedBinBoundaries").unwrap().as_array().unwrap();
        let counts = hist.get("fileCounts").unwrap().as_array().unwrap();
        let bytes = hist.get("totalBytes").unwrap().as_array().unwrap();
        assert_eq!(boundaries.len(), 95);
        assert_eq!(counts.len(), 95);
        assert_eq!(bytes.len(), 95);
        // All 5 files are in bin 0 (< 8KB)
        assert_eq!(counts[0].as_i64().unwrap(), 5);
        assert_eq!(bytes[0].as_i64().unwrap(), 1024); // 100+200+300+150+274
    }

    #[test]
    fn test_write_crc_file_already_exists() {
        let (engine, crc_path) = writer_test_env(0);
        let crc = test_crc(/* ict_supported */ true, /* ict_enabled */ true);

        try_write_crc_file(&engine, crc_path.location.as_url(), &crc).unwrap();

        // Second write should fail (never overwrites)
        let result = try_write_crc_file(&engine, crc_path.location.as_url(), &crc);
        assert!(matches!(
            assert_kernel_error(&result.unwrap_err()).without_backtrace(),
            KernelError::FileAlreadyExists(_)
        ));
    }

    #[rstest]
    fn test_write_rejects_indeterminate_file_stats_with_checksum_write_unsupported(
        #[values(None, Some("UNKNOWN"))] unsupported_operation: Option<&str>,
    ) {
        let (engine, crc_path) = writer_test_env(0);
        let mut crc = test_crc(/* ict_supported */ true, /* ict_enabled */ true);
        crc.file_stats_state = FileStatsState::Indeterminate {
            unsupported_operation: unsupported_operation.map(str::to_owned),
        };
        let result = try_write_crc_file(&engine, crc_path.location.as_url(), &crc);
        let expected = match unsupported_operation {
            Some(operation) => {
                format!("Cannot write CRC file incrementally: unsupported operation {operation:?}")
            }
            None => "Cannot write CRC file with Indeterminate file stats".to_string(),
        };
        assert!(matches!(
            assert_kernel_error(&result.unwrap_err()).without_backtrace(),
            KernelError::ChecksumWriteUnsupported(message) if message == &expected
        ));
    }

    #[rstest]
    #[case::not_supported(false, None, Ok(false))]
    #[case::supported_not_enabled(true, Some("false"), Ok(false))]
    #[case::supported_and_enabled(true, Some("true"), Ok(true))]
    #[case::uppercase_enabled(true, Some("TRUE"), Ok(true))]
    #[case::mixed_case_enabled(true, Some("True"), Ok(true))]
    #[case::uppercase_disabled(true, Some("FALSE"), Ok(false))]
    #[case::invalid(true, Some("invalid"), Err(()))]
    fn test_write_enforces_ict_enablement_value_consistency(
        #[case] ict_supported: bool,
        #[case] raw: Option<&str>,
        #[case] expected_enablement: StdResult<bool, ()>,
        #[values(false, true)] ict_value_present: bool,
    ) {
        // GIVEN: the stored enablement spelling and CRC timestamp vary independently.
        let (engine, crc_path) = writer_test_env(0);
        let mut crc = test_crc(ict_supported, false /* ict_enabled */);
        if let Some(raw) = raw {
            crc.metadata = crc
                .metadata
                .with_configuration_entry(ENABLE_IN_COMMIT_TIMESTAMPS, raw);
        }
        if !ict_value_present {
            crc.in_commit_timestamp_opt = None;
        }

        // WHEN: the CRC is written using the shared property definition.
        let result = try_write_crc_file(&engine, crc_path.location.as_url(), &crc);

        // THEN: invalid settings fail, and every enabled spelling requires the timestamp.
        match expected_enablement {
            Err(()) => {
                let error = result.unwrap_err().to_string();
                assert!(error.contains(ENABLE_IN_COMMIT_TIMESTAMPS), "{error}");
                assert!(error.contains(raw.unwrap()), "{error}");
            }
            Ok(ict_enabled) => {
                if !ict_enabled || ict_value_present {
                    result.unwrap();
                } else {
                    let error = result.unwrap_err();
                    assert!(
                        matches!(
                            assert_kernel_error(&error).without_backtrace(),
                            KernelError::ChecksumWriteUnsupported(_)
                        ),
                        "{error}"
                    );
                }
            }
        }
    }
}
