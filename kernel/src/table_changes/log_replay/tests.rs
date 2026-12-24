use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use itertools::Itertools;
use rstest::rstest;
use test_utils::LoggingTest;

use super::TableChangesScanMetadata;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::Snapshot;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::LastManifestCommit;
use crate::actions::{Add, Cdc, CommitInfo, Metadata, Protocol, Remove};
use crate::engine::sync::SyncEngine;
use crate::expressions::expr;
use crate::log_segment::LogSegment;
use crate::path::ParsedLogPath;
use crate::scan::PhysicalPredicate;
use crate::scan::state::DvInfo;
use crate::schema::{DataType, SchemaRef, StructField, schema, schema_ref};
use crate::table_changes::CdfMode;
use crate::table_changes::log_replay::LogReplayScanner;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::table_changes::scan_file::{CdfScanFileType, scan_metadata_to_scan_file};
use crate::table_changes::test_utils::{
    row_tracking_metadata, row_tracking_table_config, test_deletion_vector,
};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{ColumnMappingMode, TableFeature};
use crate::table_properties::{
    ENABLE_CHANGE_DATA_FEED, ENABLE_ROW_TRACKING, ROW_TRACKING_SUSPENDED,
};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    TestCommit, adaptive_metadata_protocol_and_metadata, checkpoint_line, commit_info_line,
    minimal_checkpoint_action, setup_adaptive_metadata_table, setup_table, table_with_commits,
    txn_line, write_commit, write_ict_commit,
};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::unit_test_utils::parse_json_batch;
use crate::unit_test_utils::{
    Action, LocalMockTable, MockProtocolBuilder, MockTableConfigurationBuilder,
    assert_result_error_with_message,
};
use crate::{
    DeltaErrorCondition, Engine, Error, KernelError, Predicate, Result, ResultIterator, Version,
};

fn table_changes_action_iter<I>(
    engine: Arc<dyn Engine>,
    configuration: &TableConfiguration,
    commits: I,
    schema: SchemaRef,
    predicate: Option<(crate::PredicateRef, SchemaRef)>,
) -> Result<impl ResultIterator<TableChangesScanMetadata>>
where
    I: IntoIterator<Item = ParsedLogPath>,
{
    let commits: Vec<_> = commits.into_iter().collect();
    let end = commits
        .last()
        .map_or(configuration.version(), |c| c.version);
    super::table_changes_action_iter(
        engine,
        configuration,
        commits,
        schema,
        predicate,
        configuration.version()..=end,
    )
}

fn table_changes_action_iter_with_mode<I>(
    engine: Arc<dyn Engine>,
    configuration: &TableConfiguration,
    commits: I,
    schema: SchemaRef,
    predicate: Option<(crate::PredicateRef, SchemaRef)>,
    mode: CdfMode,
) -> Result<impl ResultIterator<TableChangesScanMetadata>>
where
    I: IntoIterator<Item = ParsedLogPath>,
{
    let commits: Vec<_> = commits.into_iter().collect();
    let end = commits
        .last()
        .map_or(configuration.version(), |c| c.version);
    super::table_changes_action_iter_with_mode(
        engine,
        configuration,
        commits,
        schema,
        predicate,
        configuration.version()..=end,
        mode,
    )
}

fn get_schema() -> SchemaRef {
    schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    }
}

fn get_default_table_config(table_root: &url::Url) -> TableConfiguration {
    MockTableConfigurationBuilder::new()
        .with_schema(get_schema())
        .with_properties([(ENABLE_CHANGE_DATA_FEED, "true")])
        .with_column_mapping(ColumnMappingMode::None)
        // CDF requires min_writer_version = 4
        .with_protocol(MockProtocolBuilder::new().with_versions(1, 4).build())
        .with_table_root(table_root)
        .build()
}

/// Helper to create a Metadata action with the given schema and configuration
fn metadata_action(schema: SchemaRef, configuration: HashMap<String, String>) -> Action {
    Action::Metadata(
        Metadata::try_new(None, None, schema.clone(), vec![], 0, configuration).unwrap(),
    )
}

/// Helper to create a Metadata action with row tracking enabled
fn metadata_with_row_tracking(schema: SchemaRef) -> Action {
    Action::Metadata(row_tracking_metadata(schema))
}

/// Runs row-tracking log replay over all commits of `mock_table` against the given end schema.
fn execute_row_tracking(
    engine: Arc<dyn Engine>,
    mock_table: &LocalMockTable,
    end_schema: SchemaRef,
) -> Result<Vec<TableChangesScanMetadata>> {
    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)?.into_iter();
    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = row_tracking_table_config(table_root_url, get_schema());
    table_changes_action_iter_with_mode(
        engine,
        &table_config,
        commits,
        end_schema,
        None,
        CdfMode::RowTracking,
    )?
    .try_collect()
}

/// Helper to create a Metadata action with CDF enabled
fn metadata_with_cdf(schema: SchemaRef) -> Action {
    metadata_action(
        schema,
        HashMap::from([("delta.enableChangeDataFeed".to_string(), "true".to_string())]),
    )
}

/// Helper to create a Protocol action
fn protocol_action(
    min_reader: i32,
    min_writer: i32,
    reader_features: Option<Vec<TableFeature>>,
    writer_features: Option<Vec<TableFeature>>,
) -> Action {
    Action::Protocol(
        Protocol::try_new(min_reader, min_writer, reader_features, writer_features).unwrap(),
    )
}

/// Helper to execute table_changes_action_iter for a specific version range
fn execute_table_changes(
    engine: Arc<dyn Engine>,
    mock_table: &LocalMockTable,
    start_version: Version,
    end_version: Option<Version>,
) -> Result<Vec<TableChangesScanMetadata>> {
    let commits = get_segment(
        engine.as_ref(),
        mock_table.table_root(),
        start_version,
        end_version,
    )?
    .into_iter();
    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    table_changes_action_iter(engine, &table_config, commits, get_schema(), None)?.try_collect()
}

/// Helper to assert midstream failure pattern:
/// - Reading v0 alone succeeds
/// - Reading v0-v1 fails with ChangeDataFeedUnsupported
/// - Reading v1 alone fails with ChangeDataFeedUnsupported
fn assert_midstream_failure(engine: Arc<dyn Engine>, mock_table: &LocalMockTable) {
    // Reading just the first commit (0 to 0) should succeed
    let res_v0 = execute_table_changes(engine.clone(), mock_table, 0, Some(0));
    assert!(res_v0.is_ok(), "Reading version 0 alone should succeed");

    // Reading commits 0-1 should fail
    let res_v0_v1 = execute_table_changes(engine.clone(), mock_table, 0, Some(1));
    assert!(
        matches!(
            res_v0_v1,
            Err(Error::Kernel(KernelError::ChangeDataFeedUnsupported(_)))
        ),
        "Reading versions 0-1 should fail"
    );

    // Reading just commit 1 should also fail
    let res_v1 = execute_table_changes(engine, mock_table, 1, Some(1));
    assert!(
        matches!(
            res_v1,
            Err(Error::Kernel(KernelError::ChangeDataFeedUnsupported(_)))
        ),
        "Reading version 1 alone should fail"
    );
}

fn get_segment(
    engine: &dyn Engine,
    path: &Path,
    start_version: Version,
    end_version: impl Into<Option<Version>>,
) -> Result<Vec<ParsedLogPath>> {
    let table_root = url::Url::from_directory_path(path).unwrap();
    let log_root = table_root.join("_delta_log/").map_err(KernelError::from)?;
    let log_segment = LogSegment::for_table_changes(
        engine.storage_handler().as_ref(),
        log_root,
        start_version,
        end_version,
    )?;
    Ok(log_segment.listed.ascending_commit_files)
}

fn result_to_sv(iter: impl ResultIterator<TableChangesScanMetadata>) -> Vec<bool> {
    iter.map_ok(|scan_metadata| scan_metadata.selection_vector.into_iter())
        .flatten_ok()
        .try_collect()
        .unwrap()
}

#[tokio::test]
async fn metadata_protocol() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    mock_table
        .commit([
            Action::Metadata(
                Metadata::try_new(
                    None,
                    None,
                    get_schema(),
                    vec![],
                    0,
                    HashMap::from([
                        ("delta.enableChangeDataFeed".to_string(), "true".to_string()),
                        (
                            "delta.enableDeletionVectors".to_string(),
                            "true".to_string(),
                        ),
                        ("delta.columnMapping.mode".to_string(), "none".to_string()),
                    ]),
                )
                .unwrap(),
            ),
            Action::Protocol(
                Protocol::try_new_modern(
                    [TableFeature::DeletionVectors],
                    [TableFeature::DeletionVectors, TableFeature::ChangeDataFeed],
                )
                .unwrap(),
            ),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let scan_batches =
        table_changes_action_iter(engine, &table_config, commits, get_schema(), None).unwrap();
    let sv = result_to_sv(scan_batches);
    assert_eq!(sv, &[false, false]);
}
#[tokio::test]
async fn cdf_not_enabled() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    // Commit metadata without CDF property to test that CDF is rejected
    mock_table
        .commit([Action::Metadata(
            Metadata::try_new(None, None, get_schema(), vec![], 0, HashMap::new()).unwrap(),
        )])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let res: Result<Vec<_>> =
        table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
            .unwrap()
            .try_collect();

    assert!(matches!(
        res,
        Err(Error::Kernel(KernelError::ChangeDataFeedUnsupported(_)))
    ));
}

#[tokio::test]
async fn unsupported_reader_feature() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    mock_table
        .commit([Action::Protocol(
            Protocol::try_new_modern(
                [
                    TableFeature::DeletionVectors,
                    TableFeature::unknown("unsupportedReaderFeature"),
                ],
                [
                    TableFeature::DeletionVectors,
                    TableFeature::ChangeDataFeed,
                    TableFeature::unknown("unsupportedReaderFeature"),
                ],
            )
            .unwrap(),
        )])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let res: Result<Vec<_>> =
        table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
            .unwrap()
            .try_collect();

    assert!(matches!(
        res,
        Err(Error::Kernel(KernelError::ChangeDataFeedUnsupported(_)))
    ));
}

#[tokio::test]
async fn column_mapping_should_succeed() {
    use crate::schema::{ColumnMetadataKey, MetadataValue};

    fn cm_field(name: &str, data_type: DataType, id: i64) -> StructField {
        StructField::nullable(name, data_type).with_metadata(HashMap::from([
            (
                ColumnMetadataKey::ColumnMappingId.as_ref().to_string(),
                MetadataValue::Number(id),
            ),
            (
                ColumnMetadataKey::ColumnMappingPhysicalName
                    .as_ref()
                    .to_string(),
                MetadataValue::String(name.to_string()),
            ),
        ]))
    }

    let cm_schema = schema_ref! {
        (cm_field("id", DataType::INTEGER, 1)),
        (cm_field("value", DataType::STRING, 2)),
    };

    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    mock_table
        .commit([
            Action::Protocol(
                Protocol::try_new_modern(
                    [TableFeature::DeletionVectors, TableFeature::ColumnMapping],
                    [
                        TableFeature::DeletionVectors,
                        TableFeature::ColumnMapping,
                        TableFeature::ChangeDataFeed,
                    ],
                )
                .unwrap(),
            ),
            Action::Metadata(
                Metadata::try_new(
                    None,
                    None,
                    cm_schema.clone(),
                    vec![],
                    0,
                    HashMap::from([
                        (
                            "delta.enableDeletionVectors".to_string(),
                            "true".to_string(),
                        ),
                        ("delta.enableChangeDataFeed".to_string(), "true".to_string()),
                        ("delta.columnMapping.mode".to_string(), "id".to_string()),
                    ]),
                )
                .unwrap(),
            ),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let res: Result<Vec<_>> =
        table_changes_action_iter(engine, &table_config, commits, cm_schema, None)
            .unwrap()
            .try_collect();

    // Column mapping with CDF should now succeed
    assert!(res.is_ok(), "CDF should now support column mapping");
}

// Test that CDF fails when disabled mid-stream
#[tokio::test]
async fn cdf_disabled_midstream() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    // First commit: CDF enabled
    mock_table.commit([metadata_with_cdf(get_schema())]).await;

    // Second commit: CDF disabled
    mock_table
        .commit([metadata_action(
            get_schema(),
            HashMap::from([(
                "delta.enableChangeDataFeed".to_string(),
                "false".to_string(),
            )]),
        )])
        .await;

    assert_midstream_failure(engine, &mock_table);
}

#[rstest]
#[case::disabled(&[(ENABLE_ROW_TRACKING, "false")])]
#[case::suspended(&[
    (ENABLE_ROW_TRACKING, "false"),
    (ROW_TRACKING_SUSPENDED, "true"),
])]
#[tokio::test]
async fn row_tracking_unavailable_midstream_fails(#[case] properties: &[(&str, &str)]) {
    // GIVEN: row tracking is enabled at version 0, then disabled or suspended at version 1.
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    mock_table
        .commit([metadata_with_row_tracking(get_schema())])
        .await;
    mock_table
        .commit([metadata_action(
            get_schema(),
            properties
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        )])
        .await;

    // WHEN: row-tracking CDF replays the metadata transition.
    let res = execute_row_tracking(engine, &mock_table, get_schema()).map(|_| ());
    // THEN: the Delta error identifies version 1 and preserves its commit context and Kernel cause.
    let Error::Delta(error) = res.unwrap_err() else {
        panic!("expected row-tracking transition error")
    };
    assert_eq!(
        error.name(),
        "DELTA_CHANGELOG_ROW_TRACKING_DISABLED_IN_RANGE"
    );
    assert_eq!(error.sql_state(), Some("0AKDE"));
    assert_eq!(
        error
            .parameters()
            .iter()
            .map(|p| (p.name(), p.value()))
            .collect::<Vec<_>>(),
        [("version", "1")]
    );
    let context = std::error::Error::source(&error).unwrap();
    assert_eq!(context.to_string(), "commit v=1");
    assert!(matches!(
        context.source().unwrap().downcast_ref::<KernelError>(),
        Some(KernelError::RowTrackingChangeFeedUnsupported(1))
    ));
}

fn nested_id_type(value_type: DataType) -> DataType {
    DataType::from(schema! { nullable "value": (value_type) })
}

#[rstest]
#[case::additive(DataType::INTEGER, DataType::INTEGER, false, true, true)]
#[case::type_widening(DataType::INTEGER, DataType::LONG, false, false, false)]
#[case::nested_type_widening(
    nested_id_type(DataType::INTEGER),
    nested_id_type(DataType::LONG),
    false,
    false,
    false
)]
#[case::removed_column(DataType::INTEGER, DataType::INTEGER, true, false, false)]
#[tokio::test]
async fn row_tracking_schema_compatibility(
    #[case] commit_id_type: DataType,
    #[case] end_id_type: DataType,
    #[case] commit_has_year: bool,
    #[case] end_has_year: bool,
    #[case] expect_compatible: bool,
) {
    // GIVEN: replay and read schemas differ by an added column, a removed column, or type widening.
    let schema = |id_type: DataType, has_year: bool| {
        schema_ref! {
            nullable "id": (id_type),
            nullable "value": STRING,
            ..(has_year.then(|| StructField::nullable("year", DataType::INTEGER))),
        }
    };
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    mock_table
        .commit([metadata_with_row_tracking(schema(
            commit_id_type,
            commit_has_year,
        ))])
        .await;
    // WHEN: row-tracking CDF replays the commit against the requested read schema.
    let res =
        execute_row_tracking(engine, &mock_table, schema(end_id_type, end_has_year)).map(|_| ());
    // THEN: additive changes succeed, while incompatible changes use the CDF schema condition.
    if expect_compatible {
        assert!(
            res.is_ok(),
            "expected compatible schema to succeed, got {res:?}"
        );
    } else {
        assert!(
            matches!(
                &res,
                Err(Error::Delta(error)) if error.condition() ==
                    DeltaErrorCondition::DeltaChangeDataFeedIncompatibleSchemaChange
            ),
            "expected incompatible-schema error, got {res:?}"
        );
    }
}

#[rstest]
#[case::widen_nullability(false, true, true)]
#[case::tighten_nullability(true, false, false)]
fn row_tracking_schema_compatibility_checks_nullability(
    #[case] candidate_nullable: bool,
    #[case] read_nullable: bool,
    #[case] expected: bool,
) {
    let schema = |nullable| {
        schema! {
            (StructField::new("id", DataType::INTEGER, nullable)),
        }
    };
    assert_eq!(
        CdfMode::RowTracking
            .schemas_compatible(&schema(candidate_nullable), &schema(read_nullable),),
        expected
    );
}

#[rstest]
#[case::nullable(true, true)]
#[case::non_nullable(false, false)]
fn row_tracking_schema_compatibility_requires_new_columns_to_be_nullable(
    #[case] new_column_nullable: bool,
    #[case] expected: bool,
) {
    let candidate = schema! { nullable "id": INTEGER };
    let read_schema = schema! {
        nullable "id": INTEGER,
        (StructField::new(
            "new_column",
            DataType::STRING,
            new_column_nullable,
        )),
    };
    assert_eq!(
        CdfMode::RowTracking.schemas_compatible(&candidate, &read_schema),
        expected
    );
}

// Test that unsupported protocol features added mid-stream are rejected
#[tokio::test]
async fn unsupported_protocol_feature_midstream() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    // First commit: Basic protocol with CDF enabled
    mock_table
        .commit([
            protocol_action(2, 6, None, None),
            metadata_with_cdf(get_schema()),
        ])
        .await;

    // Second commit: Protocol update with unsupported feature
    mock_table
        .commit([protocol_action(
            3,
            7,
            Some(vec![TableFeature::unknown("unsupportedFeature")]),
            Some(vec![
                TableFeature::unknown("unsupportedFeature"),
                TableFeature::ChangeDataFeed,
            ]),
        )])
        .await;

    assert_midstream_failure(engine, &mock_table);
}

#[tokio::test]
async fn row_tracking_protocol_failure_preserves_the_underlying_error() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    let unknown = TableFeature::unknown("unsupportedFeature");
    mock_table
        .commit([Action::Protocol(
            Protocol::try_new_modern(
                [unknown.clone()],
                [
                    unknown,
                    TableFeature::RowTracking,
                    TableFeature::DomainMetadata,
                ],
            )
            .unwrap(),
        )])
        .await;

    let result = execute_row_tracking(engine, &mock_table, get_schema()).map(|_| ());
    assert!(
        matches!(&result, Err(Error::Kernel(KernelError::Unsupported(_)))),
        "expected the protocol support error, got {result:?}"
    );
}

#[tokio::test]
async fn incompatible_schemas_fail() {
    async fn assert_incompatible_schema(commit_schema: SchemaRef, cdf_schema: SchemaRef) {
        // GIVEN: a CDF-enabled commit with a schema incompatible with the requested read schema.
        let engine = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();

        mock_table
            .commit([Action::Metadata(
                Metadata::try_new(
                    None,
                    None,
                    commit_schema,
                    vec![],
                    0,
                    HashMap::from([("delta.enableChangeDataFeed".to_string(), "true".to_string())]),
                )
                .unwrap(),
            )])
            .await;

        let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
            .unwrap()
            .into_iter();

        let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_config = get_default_table_config(&table_root_url);
        let expected_read_schema = cdf_schema.to_string();
        // WHEN: classic CDF replays that commit using the incompatible read schema.
        let res: Result<Vec<_>> =
            table_changes_action_iter(engine, &table_config, commits, cdf_schema, None)
                .unwrap()
                .try_collect();

        // THEN: the Delta error retains range/schema parameters and commit context above its cause.
        let Error::Delta(error) = res.err().unwrap() else {
            panic!("expected replay schema Delta error")
        };
        assert_eq!(
            error.name(),
            "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE"
        );
        assert_eq!(error.sql_state(), Some("0AKDC"));
        let parameters = error.parameters();
        assert_eq!(
            parameters.iter().map(|p| p.name()).collect::<Vec<_>>(),
            [
                "start",
                "end",
                "readSchema",
                "readVersion",
                "incompatibleVersion"
            ]
        );
        assert_eq!(parameters[0].value(), "0");
        assert_eq!(parameters[1].value(), "0");
        assert_eq!(parameters[2].value(), expected_read_schema);
        assert_eq!(parameters[3].value(), "0");
        assert_eq!(parameters[4].value(), "0");
        let context = std::error::Error::source(&error).unwrap();
        assert_eq!(context.to_string(), "commit v=0");
        assert!(matches!(
            context.source().unwrap().downcast_ref::<KernelError>(),
            Some(KernelError::ChangeDataFeedIncompatibleSchema(_, _))
        ));
    }

    // The CDF schema has fields: `id: int` and `value: string`.
    // This commit has schema with fields: `id: long`, `value: string` and `year: int` (nullable).
    let schema = schema_ref! {
        nullable "id": LONG,
        nullable "value": STRING,
        nullable "year": INTEGER,
    };
    assert_incompatible_schema(schema, get_schema()).await;

    // The CDF schema has fields: `id: int` and `value: string`.
    // This commit has schema with fields: `id: long` and `value: string`.
    let schema = schema_ref! {
        nullable "id": LONG,
        nullable "value": STRING,
    };
    assert_incompatible_schema(schema, get_schema()).await;

    // CDF schema compatibility does not apply type-widening rules.
    // The CDF schema has fields: `id: long` and `value: string`.
    // This commit has schema with fields: `id: int` and `value: string`.
    let cdf_schema = schema_ref! {
        nullable "id": LONG,
        nullable "value": STRING,
    };
    let commit_schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };
    assert_incompatible_schema(cdf_schema, commit_schema).await;

    // Note: Once schema evolution is supported, this should not return an error.
    //
    // The CDF schema has fields: nullable `id`  and nullable `value`.
    // This commit has schema with fields: non-nullable `id` and nullable `value`.
    let schema = schema_ref! {
        not_null "id": LONG,
        nullable "value": STRING,
    };
    assert_incompatible_schema(schema, get_schema()).await;

    // The CDF schema has fields: `id: int` and `value: string`.
    // This commit has schema with fields:`id: string` and `value: string`.
    let schema = schema_ref! {
        nullable "id": STRING,
        nullable "value": STRING,
    };
    assert_incompatible_schema(schema, get_schema()).await;

    // Note: Once schema evolution is supported, this should not return an error.
    // The CDF schema has fields: `id` (nullable) and `value` (nullable).
    // This commit has schema with fields: `id` (nullable).
    let schema = Arc::new(get_schema().project_as_struct(&["id"]).unwrap());
    assert_incompatible_schema(schema, get_schema()).await;
}

// Helper function to test schema evolution scenarios.
// Returns an error if schema evolution fails (which is expected currently).
async fn test_schema_evolution(
    initial_schema: SchemaRef,
    evolved_schema: SchemaRef,
) -> Result<Vec<TableChangesScanMetadata>> {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    // Create initial commit with initial schema
    mock_table
        .commit([
            metadata_with_cdf(initial_schema.clone()),
            protocol_action(1, 1, None, None),
        ])
        .await;

    // Add some data with initial schema
    mock_table
        .commit([Action::Add(Add {
            path: "file1.parquet".into(),
            data_change: true,
            ..Default::default()
        })])
        .await;

    // Evolve the schema
    mock_table
        .commit([metadata_with_cdf(evolved_schema.clone())])
        .await;

    // Add data with evolved schema
    mock_table
        .commit([Action::Add(Add {
            path: "file2.parquet".into(),
            data_change: true,
            ..Default::default()
        })])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)?.into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);

    // Try to read CDF using the evolved schema - this currently fails
    table_changes_action_iter(engine, &table_config, commits, evolved_schema, None)?.try_collect()
}

// This test demonstrates various schema evolution scenarios that currently fail
// but could be supported in the future. See: https://github.com/delta-io/delta-kernel-rs/issues/523
#[tokio::test]
async fn demonstration_schema_evolution_failures() {
    // GIVEN: a read schema adds a nullable column to the commit schema.
    let initial = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };
    let evolved = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
        nullable "new_col": INTEGER,
    };
    // WHEN: classic CDF reads across the added-column change.
    let res = test_schema_evolution(initial, evolved).await;
    // THEN: the added column produces the incompatible-schema Delta condition.
    assert!(
        matches!(
            res,
            Err(Error::Delta(ref error)) if error.name() == "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE"
        ),
        "Expected ChangeDataFeedIncompatibleSchema error for adding nullable column"
    );

    // GIVEN: the read schema widens the commit schema's id column from int to long.
    let initial = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };
    let evolved = schema_ref! {
        nullable "id": LONG,
        nullable "value": STRING,
    };
    // WHEN: classic CDF reads across the type-widening change.
    let res = test_schema_evolution(initial, evolved).await;
    // THEN: type widening produces the incompatible-schema Delta condition.
    assert!(
        matches!(
            res,
            Err(Error::Delta(ref error)) if error.name() == "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE"
        ),
        "Expected ChangeDataFeedIncompatibleSchema error for type widening"
    );

    // GIVEN: the read schema makes the commit schema's required id column nullable.
    let initial = schema_ref! {
        not_null "id": INTEGER,
        nullable "value": STRING,
    };
    let evolved = schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    };
    // WHEN: classic CDF reads across the nullability change.
    let res = test_schema_evolution(initial, evolved).await;
    // THEN: nullability change produces the incompatible-schema Delta condition.
    assert!(
        matches!(
            res,
            Err(Error::Delta(ref error)) if error.name() == "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE"
        ),
        "Expected ChangeDataFeedIncompatibleSchema error for nullability change"
    );
}

#[tokio::test]
async fn add_remove() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    mock_table
        .commit([
            Action::Add(Add {
                path: "fake_path_1".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Remove(Remove {
                path: "fake_path_2".into(),
                data_change: true,
                ..Default::default()
            }),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let sv = table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
        .unwrap()
        .flat_map(|scan_metadata| {
            let scan_metadata = scan_metadata.unwrap();
            assert_eq!(scan_metadata.remove_dvs, HashMap::new().into());
            scan_metadata.selection_vector
        })
        .collect_vec();

    assert_eq!(sv, &[true, true]);
}

#[tokio::test]
async fn filter_data_change() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    mock_table
        .commit([
            Action::Remove(Remove {
                path: "fake_path_1".into(),
                data_change: false,
                ..Default::default()
            }),
            Action::Remove(Remove {
                path: "fake_path_2".into(),
                data_change: false,
                ..Default::default()
            }),
            Action::Remove(Remove {
                path: "fake_path_3".into(),
                data_change: false,
                ..Default::default()
            }),
            Action::Remove(Remove {
                path: "fake_path_4".into(),
                data_change: false,
                ..Default::default()
            }),
            Action::Add(Add {
                path: "fake_path_5".into(),
                data_change: false,
                ..Default::default()
            }),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let sv = table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
        .unwrap()
        .flat_map(|scan_metadata| {
            let scan_metadata = scan_metadata.unwrap();
            assert_eq!(scan_metadata.remove_dvs, HashMap::new().into());
            scan_metadata.selection_vector
        })
        .collect_vec();

    assert_eq!(sv, &[false; 5]);
}

#[tokio::test]
async fn cdc_selection() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    mock_table
        .commit([Action::Add(Add {
            path: "fake_path_1".into(),
            data_change: true,
            ..Default::default()
        })])
        .await;
    mock_table
        .commit([
            Action::Remove(Remove {
                path: "fake_path_1".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Cdc(Cdc {
                path: "fake_path_3".into(),
                ..Default::default()
            }),
            Action::Cdc(Cdc {
                path: "fake_path_4".into(),
                ..Default::default()
            }),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let sv = table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
        .unwrap()
        .flat_map(|scan_metadata| {
            let scan_metadata = scan_metadata.unwrap();
            assert_eq!(scan_metadata.remove_dvs, HashMap::new().into());
            scan_metadata.selection_vector
        })
        .collect_vec();

    assert_eq!(sv, &[true, false, true, true]);
}

#[tokio::test]
async fn dv() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    let deletion_vector1 = test_deletion_vector("vBn[lx{q8@P<9BNH/isA", 2);
    let deletion_vector2 = test_deletion_vector("U5OWRz5k%CFT.Td}yCPW", 3);
    // - fake_path_1 undergoes a restore. All rows are restored, so the deletion vector is removed.
    // - All remaining rows of fake_path_2 are deleted
    mock_table
        .commit([
            Action::Remove(Remove {
                path: "fake_path_1".into(),
                data_change: true,
                deletion_vector: Some(deletion_vector1.clone()),
                ..Default::default()
            }),
            Action::Add(Add {
                path: "fake_path_1".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Remove(Remove {
                path: "fake_path_2".into(),
                data_change: true,
                deletion_vector: Some(deletion_vector2.clone()),
                ..Default::default()
            }),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let expected_remove_dvs = HashMap::from([(
        "fake_path_1".to_string(),
        DvInfo {
            deletion_vector: Some(deletion_vector1.clone()),
        },
    )])
    .into();
    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let sv = table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
        .unwrap()
        .flat_map(|scan_metadata| {
            let scan_metadata = scan_metadata.unwrap();
            assert_eq!(scan_metadata.remove_dvs, expected_remove_dvs);
            scan_metadata.selection_vector
        })
        .collect_vec();

    assert_eq!(sv, &[false, true, true]);
}

// Note: Data skipping does not work on Remove actions.
#[tokio::test]
async fn data_skipping_filter() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    let deletion_vector = Some(test_deletion_vector("vBn[lx{q8@P<9BNH/isA", 2));
    mock_table
        .commit([
            // Remove/Add pair with max value id = 6
            Action::Remove(Remove {
                path: "fake_path_1".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Add(Add {
                path: "fake_path_1".into(),
                stats: Some("{\"numRecords\":4,\"minValues\":{\"id\":4},\"maxValues\":{\"id\":6},\"nullCount\":{\"id\":3}}".into()),
                data_change: true,
                deletion_vector: deletion_vector.clone(),
                ..Default::default()
            }),
            // Remove/Add pair with max value id = 4
            Action::Remove(Remove {
                path: "fake_path_2".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Add(Add {
                path: "fake_path_2".into(),
                stats: Some("{\"numRecords\":4,\"minValues\":{\"id\":4},\"maxValues\":{\"id\":4},\"nullCount\":{\"id\":3}}".into()),
                data_change: true,
                deletion_vector,
                ..Default::default()
            }),
            // Add action with max value id = 5
            Action::Add(Add {
                path: "fake_path_3".into(),
                stats: Some("{\"numRecords\":4,\"minValues\":{\"id\":4},\"maxValues\":{\"id\":5},\"nullCount\":{\"id\":3}}".into()),
                data_change: true,
                ..Default::default()
            }),
        ])
        .await;

    // Look for actions with id > 4
    let predicate = Predicate::from_expr(expr!(col("id") > 4));
    let logical_schema = get_schema();
    let predicate =
        match PhysicalPredicate::try_new(&predicate, &logical_schema, ColumnMappingMode::None) {
            Ok(PhysicalPredicate::Some(p, s)) => Some((p, s)),
            other => panic!("Unexpected result: {other:?}"),
        };
    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let sv = table_changes_action_iter(engine, &table_config, commits, logical_schema, predicate)
        .unwrap()
        .flat_map(|scan_metadata| {
            let scan_metadata = scan_metadata.unwrap();
            scan_metadata.selection_vector
        })
        .collect_vec();

    // Note: since the first pair is a dv operation, remove action will always be filtered
    assert_eq!(sv, &[false, true, false, false, true]);
}

// The shared `for_raw_action_batch` filter prunes on partition values on the table_changes path
// too: partition values are parsed from `add.partitionValues` via `map_to_struct`, so `part = 'x'`
// drops the Add in partition `y`. The Remove in partition `y` must survive: the `OR(NOT is_add,
// ...)` guard shields non-Add rows from the predicate, so tombstones are never dropped from the
// change feed even when their partition does not match.
#[tokio::test]
async fn data_skipping_filter_prunes_partition_values_but_keeps_removes() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    mock_table
        .commit([
            Action::Add(Add {
                path: "in_x".into(),
                partition_values: HashMap::from([("part".to_string(), "x".to_string())]),
                data_change: true,
                ..Default::default()
            }),
            Action::Add(Add {
                path: "in_y".into(),
                partition_values: HashMap::from([("part".to_string(), "y".to_string())]),
                data_change: true,
                ..Default::default()
            }),
            // A tombstone in the pruned partition `y`. If the guard broke, `part = 'x'` would
            // silently drop it from the change feed.
            Action::Remove(Remove {
                path: "gone_y".into(),
                partition_values: Some(HashMap::from([("part".to_string(), "y".to_string())])),
                data_change: true,
                ..Default::default()
            }),
        ])
        .await;

    // Partitioned schema: `part` is the partition column, `id` a data column.
    let logical_schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "part": STRING,
    };
    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = MockTableConfigurationBuilder::new()
        .with_schema(logical_schema.clone())
        .with_partition_columns(["part"])
        .with_properties([(ENABLE_CHANGE_DATA_FEED, "true")])
        .with_protocol(MockProtocolBuilder::new().with_versions(1, 4).build())
        .with_table_root(table_root_url)
        .build();

    let predicate = Predicate::from_expr(expr!(col("part") == "x"));
    let predicate =
        match PhysicalPredicate::try_new(&predicate, &logical_schema, ColumnMappingMode::None) {
            Ok(PhysicalPredicate::Some(p, s)) => Some((p, s)),
            other => panic!("Unexpected result: {other:?}"),
        };
    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let sv = table_changes_action_iter(engine, &table_config, commits, logical_schema, predicate)
        .unwrap()
        .flat_map(|scan_metadata| scan_metadata.unwrap().selection_vector)
        .collect_vec();

    // Add in `x` survives, Add in `y` is pruned, and the Remove in `y` survives via the guard.
    assert_eq!(sv, &[true, false, true]);
}

// Stats-based pruning (as opposed to partition-value pruning) with a Remove present: `id > 4`
// drops the out-of-range Add via its `add.stats`, keeps the in-range Add, and the standalone
// Remove survives regardless of the predicate because non-Add rows bypass the stats filter.
#[tokio::test]
async fn data_skipping_filter_prunes_stats_but_keeps_removes() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    mock_table
        .commit([
            // Standalone Remove (no matching Add, no DV): survives as a tombstone.
            Action::Remove(Remove {
                path: "gone".into(),
                data_change: true,
                ..Default::default()
            }),
            // id in [0, 2]: provably excluded by `id > 4`.
            Action::Add(Add {
                path: "out_of_range".into(),
                stats: Some(
                    "{\"numRecords\":4,\"minValues\":{\"id\":0},\"maxValues\":{\"id\":2},\"nullCount\":{\"id\":0}}".into(),
                ),
                data_change: true,
                ..Default::default()
            }),
            // id in [4, 6]: overlaps `id > 4`, so kept.
            Action::Add(Add {
                path: "in_range".into(),
                stats: Some(
                    "{\"numRecords\":4,\"minValues\":{\"id\":4},\"maxValues\":{\"id\":6},\"nullCount\":{\"id\":0}}".into(),
                ),
                data_change: true,
                ..Default::default()
            }),
        ])
        .await;

    let logical_schema = get_schema();
    let predicate = Predicate::from_expr(expr!(col("id") > 4));
    let predicate =
        match PhysicalPredicate::try_new(&predicate, &logical_schema, ColumnMappingMode::None) {
            Ok(PhysicalPredicate::Some(p, s)) => Some((p, s)),
            other => panic!("Unexpected result: {other:?}"),
        };
    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let sv = table_changes_action_iter(engine, &table_config, commits, logical_schema, predicate)
        .unwrap()
        .flat_map(|scan_metadata| scan_metadata.unwrap().selection_vector)
        .collect_vec();

    // Remove survives, out-of-range Add is pruned, in-range Add survives.
    assert_eq!(sv, &[true, false, true]);
}

#[tokio::test]
async fn failing_protocol() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    let protocol = Protocol::try_new_modern(["fake_feature"], ["fake_feature"]).unwrap();

    mock_table
        .commit([
            Action::Add(Add {
                path: "fake_path_1".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Remove(Remove {
                path: "fake_path_2".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Protocol(protocol),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let res: Result<Vec<_>> =
        table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
            .unwrap()
            .try_collect();

    assert_result_error_with_message(
        res,
        "Change data feed is unsupported for the table at version 0",
    );
}

#[tokio::test]
async fn file_meta_timestamp() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    mock_table
        .commit([Action::Add(Add {
            path: "fake_path_1".into(),
            data_change: true,
            ..Default::default()
        })])
        .await;

    let mut commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let commit = commits.next().unwrap();
    let file_meta_ts = commit.location.last_modified;
    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let mut table_config = get_default_table_config(&table_root_url);
    let scanner = LogReplayScanner::try_new(
        engine.as_ref(),
        &mut table_config,
        commit,
        &get_schema(),
        0..=0,
        CdfMode::ChangeDataFeed,
    )
    .unwrap();
    assert_eq!(scanner.timestamp, file_meta_ts);
}

#[tokio::test]
async fn print_table_configuration() {
    let tracing_guard = LoggingTest::new();

    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    mock_table
        .commit([
            Action::Metadata(
                Metadata::try_new(
                    None,
                    None,
                    get_schema(),
                    vec![],
                    0,
                    HashMap::from([
                        ("delta.enableChangeDataFeed".to_string(), "true".to_string()),
                        (
                            "delta.enableDeletionVectors".to_string(),
                            "true".to_string(),
                        ),
                        ("delta.columnMapping.mode".to_string(), "none".to_string()),
                    ]),
                )
                .unwrap(),
            ),
            Action::Protocol(
                Protocol::try_new_modern(
                    [TableFeature::DeletionVectors],
                    [TableFeature::DeletionVectors, TableFeature::ChangeDataFeed],
                )
                .unwrap(),
            ),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);

    let _scan_batches: Result<Vec<_>> =
        table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
            .unwrap()
            .try_collect();

    let log_output = tracing_guard.logs();

    assert!(log_output.contains("Table configuration updated during CDF query"));
    assert!(log_output.contains("version=0"));
    assert!(log_output.contains("id="));
    assert!(log_output.contains("writerFeatures=[deletionVectors, changeDataFeed]"));
    assert!(log_output.contains("minReaderVersion=3"));
    assert!(log_output.contains("minWriterVersion=7"));
    assert!(log_output.contains("schemaString={\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"value\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}"));
    assert!(log_output.contains("configuration="));
    assert!(log_output.contains("\"delta.enableChangeDataFeed\": \"true\""));
    assert!(log_output.contains("\"delta.columnMapping.mode\": \"none\""));
    assert!(log_output.contains("\"delta.enableDeletionVectors\": \"true\""));
}

#[tokio::test]
async fn print_table_info_post_phase1() {
    let tracing_guard = LoggingTest::new();

    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();
    // This specific commit (with these actions) isn't necessary to test the tracing for this test,
    // we just need to have one commit with any actions
    mock_table
        .commit([
            Action::Metadata(
                Metadata::try_new(
                    None,
                    None,
                    get_schema(),
                    vec![],
                    0,
                    HashMap::from([
                        ("delta.enableChangeDataFeed".to_string(), "true".to_string()),
                        (
                            "delta.enableDeletionVectors".to_string(),
                            "true".to_string(),
                        ),
                        ("delta.columnMapping.mode".to_string(), "none".to_string()),
                    ]),
                )
                .unwrap(),
            ),
            Action::Protocol(
                Protocol::try_new_modern(
                    [TableFeature::DeletionVectors],
                    [TableFeature::DeletionVectors, TableFeature::ChangeDataFeed],
                )
                .unwrap(),
            ),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);

    let _scan_batches: Result<Vec<_>> =
        table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
            .unwrap()
            .try_collect();

    let log_output = tracing_guard.logs();

    assert!(log_output.contains("Phase 1 of CDF query processing completed"));
    assert!(log_output.contains("id="));
    assert!(log_output.contains("remove_dvs_size=0"));
    assert!(log_output.contains("has_cdc_action=false"));
    assert!(log_output.contains("file_path="));
    assert!(log_output.contains("version=0"));
    assert!(log_output.contains("timestamp="));
}

#[tokio::test]
async fn print_table_info_post_phase1_has_cdc() {
    let tracing_guard = LoggingTest::new();

    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    mock_table
        .commit([
            Action::Add(Add {
                path: "fake_path_1".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Cdc(Cdc {
                path: "fake_path_2".into(),
                ..Default::default()
            }),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);

    let _scan_batches: Result<Vec<_>> =
        table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
            .unwrap()
            .try_collect();

    let log_output = tracing_guard.logs();

    assert!(log_output.contains("Phase 1 of CDF query processing completed"));
    assert!(log_output.contains("id="));
    assert!(log_output.contains("remove_dvs_size=0"));
    assert!(log_output.contains("has_cdc_action=true"));
    assert!(log_output.contains("file_path="));
    assert!(log_output.contains("version=0"));
    assert!(log_output.contains("timestamp="));
}

#[tokio::test]
async fn print_table_info_post_phase1_has_dv() {
    let tracing_guard = LoggingTest::new();

    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    let deletion_vector1 = test_deletion_vector("vBn[lx{q8@P<9BNH/isA", 2);
    let deletion_vector2 = test_deletion_vector("U5OWRz5k%CFT.Td}yCPW", 3);
    // - fake_path_1 undergoes a restore. All rows are restored, so the deletion vector is removed.
    // - All remaining rows of fake_path_2 are deleted
    mock_table
        .commit([
            Action::Remove(Remove {
                path: "fake_path_1".into(),
                data_change: true,
                deletion_vector: Some(deletion_vector1.clone()),
                ..Default::default()
            }),
            Action::Add(Add {
                path: "fake_path_1".into(),
                data_change: true,
                ..Default::default()
            }),
            Action::Remove(Remove {
                path: "fake_path_2".into(),
                data_change: true,
                deletion_vector: Some(deletion_vector2.clone()),
                ..Default::default()
            }),
        ])
        .await;

    let commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let table_config = get_default_table_config(&table_root_url);
    let _scan_batches: Result<Vec<_>> =
        table_changes_action_iter(engine, &table_config, commits, get_schema(), None)
            .unwrap()
            .try_collect();

    let log_output = tracing_guard.logs();

    let expected_remove_dvs: Arc<HashMap<String, DvInfo>> = HashMap::from([(
        "fake_path_1".to_string(),
        DvInfo {
            deletion_vector: Some(deletion_vector1.clone()),
        },
    )])
    .into();

    assert!(log_output.contains("Phase 1 of CDF query processing completed"));
    assert!(log_output.contains("id="));
    assert!(log_output.contains(&format!("remove_dvs_size={}", expected_remove_dvs.len())));
    assert!(log_output.contains("has_cdc_action=false"));
    assert!(log_output.contains("file_path="));
    assert!(log_output.contains("version=0"));
    assert!(log_output.contains("timestamp="));
}

#[tokio::test]
async fn test_timestamp_with_ict_enabled() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    mock_table
        .commit([
            Action::CommitInfo(CommitInfo::new(1000, Some(2000), None, None, false)),
            Action::Metadata(
                Metadata::try_new(
                    None,
                    None,
                    get_schema(),
                    vec![],
                    0,
                    HashMap::from([
                        ("delta.enableChangeDataFeed".to_string(), "true".to_string()),
                        (
                            "delta.enableInCommitTimestamps".to_string(),
                            "true".to_string(),
                        ),
                    ]),
                )
                .unwrap(),
            ),
            Action::Protocol(
                Protocol::try_new_modern(
                    [TableFeature::DeletionVectors],
                    [
                        TableFeature::InCommitTimestamp,
                        TableFeature::ChangeDataFeed,
                        TableFeature::DeletionVectors,
                    ],
                )
                .unwrap(),
            ),
        ])
        .await;

    let mut commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let commit = commits.next().unwrap();
    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let mut table_config = get_default_table_config(&table_root_url);
    let scanner = LogReplayScanner::try_new(
        engine.as_ref(),
        &mut table_config,
        commit,
        &get_schema(),
        0..=0,
        CdfMode::ChangeDataFeed,
    )
    .unwrap();
    assert_eq!(scanner.timestamp, 2000);
}

#[tokio::test]
async fn test_timestamp_with_ict_disabled() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    mock_table
        .commit([
            Action::CommitInfo(CommitInfo::new(1000, Some(2000), None, None, false)),
            Action::Metadata(
                Metadata::try_new(
                    None,
                    None,
                    get_schema(),
                    vec![],
                    0,
                    HashMap::from([("delta.enableChangeDataFeed".to_string(), "true".to_string())]),
                )
                .unwrap(),
            ),
            Action::Protocol(
                Protocol::try_new_modern(
                    [TableFeature::DeletionVectors],
                    [
                        TableFeature::InCommitTimestamp,
                        TableFeature::ChangeDataFeed,
                        TableFeature::DeletionVectors,
                    ],
                )
                .unwrap(),
            ),
        ])
        .await;

    let mut commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let commit = commits.next().unwrap();
    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let mut table_config = get_default_table_config(&table_root_url);
    let scanner = LogReplayScanner::try_new(
        engine.as_ref(),
        &mut table_config,
        commit.clone(),
        &get_schema(),
        0..=0,
        CdfMode::ChangeDataFeed,
    )
    .unwrap();
    assert_ne!(scanner.timestamp, 2000);
    assert_eq!(scanner.timestamp, commit.location.last_modified);
}

#[tokio::test]
async fn test_timestamp_with_commit_info_not_first() {
    let engine = Arc::new(SyncEngine::new());
    let mut mock_table = LocalMockTable::new();

    mock_table
        .commit([
            Action::Metadata(
                Metadata::try_new(
                    None,
                    None,
                    get_schema(),
                    vec![],
                    0,
                    HashMap::from([
                        ("delta.enableChangeDataFeed".to_string(), "true".to_string()),
                        (
                            "delta.enableInCommitTimestamps".to_string(),
                            "true".to_string(),
                        ),
                    ]),
                )
                .unwrap(),
            ),
            Action::Protocol(
                Protocol::try_new_modern(
                    [TableFeature::DeletionVectors],
                    [
                        TableFeature::InCommitTimestamp,
                        TableFeature::ChangeDataFeed,
                        TableFeature::DeletionVectors,
                    ],
                )
                .unwrap(),
            ),
            Action::CommitInfo(CommitInfo::new(1000, Some(2000), None, None, false)),
        ])
        .await;

    let mut commits = get_segment(engine.as_ref(), mock_table.table_root(), 0, None)
        .unwrap()
        .into_iter();

    let commit = commits.next().unwrap();
    let table_root_url = url::Url::from_directory_path(mock_table.table_root()).unwrap();
    let mut table_config = get_default_table_config(&table_root_url);
    let result = LogReplayScanner::try_new(
        engine.as_ref(),
        &mut table_config,
        commit,
        &get_schema(),
        0..=0,
        CdfMode::ChangeDataFeed,
    );

    // Should error because ICT is enabled but not found in the first action
    assert_result_error_with_message(
        result,
        "In-commit timestamp is enabled but not found in commit at version 0",
    );
}

#[cfg(feature = "adaptive-metadata-in-dev")]
struct TableChangesReplayCase {
    engine: SyncEngine,
    table_root: url::Url,
    expected_error: bool,
    cdc_only: bool,
    expected_files: &'static [(&'static str, CdfScanFileType)],
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn replay_case(
    engine: SyncEngine,
    table_root: url::Url,
    expected_error: bool,
    cdc_only: bool,
    expected_files: &'static [(&'static str, CdfScanFileType)],
) -> TableChangesReplayCase {
    TableChangesReplayCase {
        engine,
        table_root,
        expected_error,
        cdc_only,
        expected_files,
    }
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn setup_log_commit() -> TableChangesReplayCase {
    let (engine, table_root) = table_with_commits(&[TestCommit::add("file")]);
    replay_case(
        engine,
        table_root,
        false,
        false,
        &[("file", CdfScanFileType::Add)],
    )
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn setup_tree_only_commit() -> TableChangesReplayCase {
    let (engine, table_root) = table_with_commits(&[TestCommit::tree_only(1)]);
    replay_case(engine, table_root, true, false, &[])
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn setup_lagging_commit() -> TableChangesReplayCase {
    let (engine, table_root) = table_with_commits(&[TestCommit::add("file").manifest_commit(0)]);
    replay_case(
        engine,
        table_root,
        false,
        false,
        &[("file", CdfScanFileType::Add)],
    )
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn setup_duplicate_roots() -> TableChangesReplayCase {
    let (engine, table_root) = setup_adaptive_metadata_table();
    let first_root = LastManifestCommit::new(1, 0).unwrap();
    let matching_root = LastManifestCommit::new(1, 1).unwrap();
    let checkpoint = minimal_checkpoint_action("_delta_log/_manifests/root.avro", 1).unwrap();
    let rows = vec![
        commit_info_line(2, Some(&first_root)),
        commit_info_line(2, Some(&matching_root)),
        checkpoint_line(&checkpoint),
    ];
    write_commit(&engine, &table_root, 1, parse_json_batch(rows.into())).unwrap();
    replay_case(engine, table_root, true, false, &[])
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn setup_non_amt_matching_pointer() -> TableChangesReplayCase {
    let (engine, table_root) = setup_table().unwrap();
    let pointer = LastManifestCommit::new(1, 1).unwrap();
    let add = serde_json::json!({"add": {
        "path": "inline.parquet",
        "partitionValues": {},
        "size": 1,
        "modificationTime": 0,
        "dataChange": true,
    }});
    write_ict_commit(&engine, &table_root, 1, Some(&pointer), &add.to_string());
    replay_case(
        engine,
        table_root,
        false,
        false,
        &[("inline.parquet", CdfScanFileType::Add)],
    )
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn setup_cdc_tree_only_commit() -> TableChangesReplayCase {
    let (engine, table_root) = setup_adaptive_metadata_table();
    let pointer = LastManifestCommit::new(1, 1).unwrap();
    let checkpoint = minimal_checkpoint_action("_delta_log/_manifests/root.avro", 1).unwrap();
    let actions = format!(
        "{}\n{}\n{}",
        serde_json::json!({"add": {
            "path": "inline.parquet",
            "partitionValues": {},
            "size": 1,
            "modificationTime": 0,
            "dataChange": true,
        }}),
        serde_json::json!({"cdc": {
            "path": "cdc.parquet",
            "partitionValues": {},
            "size": 1,
            "dataChange": false,
        }}),
        checkpoint_line(&checkpoint),
    );
    write_ict_commit(&engine, &table_root, 1, Some(&pointer), &actions);
    replay_case(
        engine,
        table_root,
        false,
        true,
        &[("cdc.parquet", CdfScanFileType::Cdc)],
    )
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn setup_upgrade_tree_only_commit() -> TableChangesReplayCase {
    let engine = SyncEngine::in_memory();
    let table_root = url::Url::parse("memory:///").unwrap();
    let (amt_protocol, metadata) = adaptive_metadata_protocol_and_metadata();
    let previous_protocol = MockProtocolBuilder::new()
        .with_features([
            TableFeature::ColumnMapping,
            TableFeature::DeletionVectors,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
            TableFeature::InCommitTimestamp,
        ])
        .build();
    let initial_actions = format!(
        "{}\n{}",
        serde_json::json!({"protocol": previous_protocol}),
        serde_json::json!({"metaData": metadata}),
    );
    write_ict_commit(&engine, &table_root, 0, None, &initial_actions);
    let checkpoint = minimal_checkpoint_action("_delta_log/_manifests/root.avro", 1).unwrap();
    let padding_actions = (0..2048)
        .map(|version| txn_line("padding", version))
        .collect::<Vec<_>>()
        .join("\n");
    let actions = format!(
        "{}\n{}\n{}",
        padding_actions,
        serde_json::json!({"protocol": amt_protocol}),
        checkpoint_line(&checkpoint)
    );
    write_ict_commit(
        &engine,
        &table_root,
        1,
        Some(&LastManifestCommit::new(1, 1).unwrap()),
        &actions,
    );
    replay_case(engine, table_root, true, false, &[])
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[rstest]
#[case::log(setup_log_commit)]
#[case::tree_only(setup_tree_only_commit)]
#[case::lagging(setup_lagging_commit)]
#[case::duplicate_roots(setup_duplicate_roots)]
#[case::non_amt_pointer(setup_non_amt_matching_pointer)]
#[case::cdc(setup_cdc_tree_only_commit)]
#[case::protocol_upgrade(setup_upgrade_tree_only_commit)]
fn tree_only_commits_fail_table_changes(
    #[case] setup: fn() -> TableChangesReplayCase,
    #[values(CdfMode::ChangeDataFeed, CdfMode::RowTracking)] mode: CdfMode,
) {
    // GIVEN: a commit with the selected pointer, protocol, and file-action state.
    let setup = setup();
    let engine = Arc::new(setup.engine);
    let snapshot = Snapshot::builder_for(setup.table_root.clone())
        .at_version(0)
        .build(engine.as_ref())
        .unwrap();
    let mut configuration = snapshot.table_configuration().clone();
    let segment = LogSegment::for_table_changes(
        engine.storage_handler().as_ref(),
        setup.table_root.join("_delta_log/").unwrap(),
        1,
        Some(1),
    )
    .unwrap();
    let commit = segment
        .listed
        .ascending_commit_files
        .into_iter()
        .next()
        .unwrap();
    let schema = configuration.logical_schema_ref().clone();

    // WHEN: TableChanges prepares and selects file actions for the commit.
    let result = LogReplayScanner::try_new(
        engine.as_ref(),
        &mut configuration,
        commit,
        &schema,
        1..=1,
        mode,
    );
    let expected_error = setup.expected_error || (setup.cdc_only && mode == CdfMode::RowTracking);

    // THEN: tree-only file-action reads fail; successful CDF reads select the expected files.
    if expected_error {
        assert_result_error_with_message(
            result,
            "Commit 1 records its file changes only in the adaptiveMetadata tree",
        );
    } else {
        let scanner = result.unwrap();
        let batches = scanner.into_scan_batches(engine.clone(), None).unwrap();
        let batches = batches.map(|batch| batch.map_err(Error::from));
        let files: Vec<_> = scan_metadata_to_scan_file(batches).try_collect().unwrap();
        let actual: Vec<_> = files
            .into_iter()
            .map(|file| (file.path, file.scan_type))
            .collect();
        let expected: Vec<_> = setup
            .expected_files
            .iter()
            .map(|(path, scan_type)| ((*path).to_string(), *scan_type))
            .collect();
        assert_eq!(actual, expected);
    }
}
