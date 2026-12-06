//! Integration tests for the public protocol, metadata, and column-mapping facts of a table.

use std::path::PathBuf;

use delta_kernel::actions::{Metadata, Protocol, ReaderProtocol};
use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::schema::StructType;
use delta_kernel::table_configuration::TableConfiguration;
use delta_kernel::table_features::{
    ColumnMappingMode, Operation, TableFeature, parse_clustering_columns,
};
use delta_kernel::{KernelError, Snapshot};
use rstest::rstest;
use serde_json::json;
use url::Url;

fn table_url(rel_path: &str) -> Url {
    let path = std::fs::canonicalize(PathBuf::from(rel_path)).unwrap();
    Url::from_directory_path(path).unwrap()
}

#[test]
fn snapshot_exposes_protocol_metadata_and_column_mapping_facts() {
    let url = table_url("./tests/data/partition_cm/name/");
    let snapshot = Snapshot::builder_for(url.as_str())
        .build(&SyncEngine::new())
        .unwrap();
    let config = snapshot.table_configuration();

    let protocol = config.protocol();
    assert_eq!(protocol.min_reader_version(), 3);
    assert_eq!(protocol.min_writer_version(), 7);
    assert_eq!(
        protocol.reader_features(),
        Some([TableFeature::ColumnMapping].as_slice())
    );
    assert_eq!(
        protocol.writer_features(),
        Some([TableFeature::ColumnMapping].as_slice())
    );

    let metadata = config.metadata();
    assert_eq!(metadata.id(), "test-partitioned-cm-name");
    assert_eq!(metadata.partition_columns(), ["category"]);
    assert_eq!(
        metadata.configuration().get("delta.columnMapping.mode"),
        Some(&"name".to_string())
    );

    assert_eq!(config.column_mapping_mode(), ColumnMappingMode::Name);
    let schema = snapshot.schema();
    let category = schema.field("category").unwrap();
    assert_eq!(
        category.physical_name(config.column_mapping_mode()),
        "col-6dc68f07-711d-4f00-8bd6-1f5bc698e8ad"
    );
    assert_eq!(category.column_mapping_id(), Some(2));
    assert_eq!(category.physical_name(ColumnMappingMode::None), "category");
}

#[test]
fn table_configuration_validates_supplied_actions_as_a_snapshot_load_does() {
    let url = table_url("./tests/data/partition_cm/name/");
    let snapshot = Snapshot::builder_for(url.as_str())
        .build(&SyncEngine::new())
        .unwrap();
    let loaded = snapshot.table_configuration();

    // Documents decoded without a log read pass the same checks a snapshot load applies.
    let config = TableConfiguration::try_new(
        loaded.metadata().clone(),
        loaded.protocol().clone(),
        url.clone(),
        snapshot.version(),
    )
    .unwrap();
    config
        .ensure_operation_supported(Operation::SnapshotLoad)
        .unwrap();
    assert_eq!(config.column_mapping_mode(), ColumnMappingMode::Name);

    // A reader feature kernel does not support is refused for a snapshot load.
    let protocol: Protocol = serde_json::from_value(json!({
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": ["columnMapping", "someFutureFeature"],
        "writerFeatures": ["columnMapping", "someFutureFeature"],
    }))
    .unwrap();
    let config =
        TableConfiguration::try_new(loaded.metadata().clone(), protocol, url, snapshot.version())
            .unwrap();
    assert!(
        config
            .ensure_operation_supported(Operation::SnapshotLoad)
            .is_err()
    );
}

#[test]
fn table_configuration_refuses_inconsistent_partition_columns() {
    let schema = StructType::try_new([delta_kernel::schema::StructField::nullable(
        "a",
        delta_kernel::schema::DataType::INTEGER,
    )])
    .unwrap();
    let metadata: Metadata = serde_json::from_value(json!({
        "id": "t",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": serde_json::to_string(&schema).unwrap(),
        "partitionColumns": ["missing"],
        "configuration": {},
    }))
    .unwrap();
    let protocol: Protocol = serde_json::from_value(json!({
        "minReaderVersion": 1,
        "minWriterVersion": 2,
    }))
    .unwrap();
    let result =
        TableConfiguration::try_new(metadata, protocol, Url::parse("memory:///t/").unwrap(), 0);
    assert!(result.is_err());
}

#[rstest]
#[case::legacy(1, None, true)]
#[case::legacy_v2(2, None, true)]
#[case::features(3, Some(vec!["columnMapping", "deletionVectors"]), true)]
#[case::unknown_feature(3, Some(vec!["someFutureFeature"]), true)]
#[case::empty_features(3, Some(vec![]), true)]
#[case::v3_without_features(3, None, false)]
#[case::features_below_v3(2, Some(vec!["columnMapping"]), false)]
#[case::writer_only_feature(3, Some(vec!["appendOnly"]), false)]
#[case::version_zero(0, None, false)]
fn reader_protocol_applies_reader_side_rules(
    #[case] version: i32,
    #[case] features: Option<Vec<&str>>,
    #[case] valid: bool,
) {
    let result = ReaderProtocol::try_new(version, features.clone());
    match result {
        Ok(reader) => {
            assert!(valid, "expected a refusal");
            assert_eq!(reader.min_reader_version(), version);
            let expected: Option<Vec<TableFeature>> =
                features.map(|f| f.into_iter().map(Into::into).collect());
            assert_eq!(reader.reader_features(), expected.as_deref());
        }
        Err(error) => {
            assert!(!valid, "unexpected refusal: {error}");
            assert!(matches!(error, KernelError::InvalidProtocol(_)), "{error}");
        }
    }
}

#[test]
fn reader_protocol_from_protocol_keeps_the_reader_half() {
    let protocol: Protocol = serde_json::from_value(json!({
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": ["deletionVectors"],
        "writerFeatures": ["deletionVectors", "appendOnly"],
    }))
    .unwrap();
    let reader = ReaderProtocol::from(&protocol);
    assert_eq!(reader.min_reader_version(), 3);
    assert_eq!(
        reader.reader_features(),
        Some([TableFeature::DeletionVectors].as_slice())
    );
}

#[test]
fn parse_clustering_columns_reads_the_domain_configuration() {
    let columns = parse_clustering_columns(r#"{"clusteringColumns":[["a"],["b","c"]]}"#).unwrap();
    let names: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
    assert_eq!(names, ["a", "b.c"]);
    assert!(parse_clustering_columns("not json").is_err());
}
