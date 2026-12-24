//! Integration tests for the CreateTable API

mod clustering;
mod column_mapping;
mod ctas;
mod file;
#[cfg(feature = "geo-type-in-dev")]
mod geospatial;
mod iceberg_compat;
mod iceberg_native_v4;
mod ict;
mod interval;
mod partitioned;
mod row_tracking;
mod timestamp_ntz;
mod variant;

use std::error::Error as StdError;
use std::sync::Arc;
use std::time::Duration;

use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::schema::{
    ColumnMetadataKey, DataType, MetadataValue, StructField, StructType, schema_ref,
};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_features::{
    TABLE_FEATURES_MIN_READER_VERSION, TABLE_FEATURES_MIN_WRITER_VERSION, TableFeature,
};
use delta_kernel::table_properties::{
    ParquetCompressionCodec, ParseIntervalError, TableProperties,
};
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::transaction::create_table::{CreateTableTransaction, create_table};
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::{Error, KernelError, KernelResult};
use rstest::rstest;
use serde_json::Value;
use test_utils::rstest_reuse::apply;
use test_utils::{
    TransactionTestHelper, assert_result_error_with_message, create_table_and_load_snapshot,
    test_all_txn_modes, test_table_setup, test_table_setup_mt,
};

/// Helper to create a simple two-column schema for tests.
/// Shared with sub-modules.
pub(crate) fn simple_schema() -> KernelResult<Arc<StructType>> {
    Ok(schema_ref! {
        nullable "id": INTEGER,
        nullable "value": STRING,
    })
}

/// Helper to create a three-column schema for partition tests (id, date, value).
/// Shared with sub-modules.
pub(crate) fn partition_test_schema() -> KernelResult<Arc<StructType>> {
    Ok(schema_ref! {
        nullable "id": INTEGER,
        nullable "date": DATE,
        nullable "value": STRING,
    })
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_create_simple_table(helper: impl TransactionTestHelper) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    // Create schema for an events table
    let schema = schema_ref! {
        nullable "event_id": LONG,
        nullable "user_id": LONG,
        nullable "event_type": STRING,
        nullable "timestamp": TIMESTAMP,
        nullable "properties": STRING,
    };

    // Create table using new API
    let txn = helper.build_txn(
        create_table(&table_path, schema.clone(), "DeltaKernel-RS/0.17.0", true),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    // Verify table was created
    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());

    assert_eq!(snapshot.version(), 0);
    assert_eq!(snapshot.schema().fields().len(), 5);

    // Verify protocol versions via snapshot
    let protocol = snapshot.table_configuration().protocol();
    assert_eq!(
        protocol.min_reader_version(),
        TABLE_FEATURES_MIN_READER_VERSION
    );
    assert_eq!(
        protocol.min_writer_version(),
        TABLE_FEATURES_MIN_WRITER_VERSION
    );
    // Verify no reader/writer features are set (empty for table features mode)
    assert!(protocol.reader_features().is_some_and(|f| f.is_empty()));
    assert!(protocol.writer_features().is_some_and(|f| f.is_empty()));

    // Verify no table properties are set via public API
    assert_eq!(snapshot.table_properties(), &TableProperties::default());

    // Verify schema field names
    let field_names: Vec<_> = snapshot
        .schema()
        .fields()
        .map(|f| f.name().to_string())
        .collect();
    assert!(field_names.contains(&"event_id".to_string()));
    assert!(field_names.contains(&"user_id".to_string()));
    assert!(field_names.contains(&"event_type".to_string()));
    assert!(field_names.contains(&"timestamp".to_string()));
    assert!(field_names.contains(&"properties".to_string()));

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::cdf_enabled(Some("true"), Some("reserved for Change Data Feed"))]
#[case::cdf_supported_only(None, None)]
#[tokio::test]
async fn create_table_validates_cdf_column_names(
    helper: impl TransactionTestHelper,
    #[case] cdf_enabled: Option<&str>,
    #[case] expected_error: Option<&str>,
    #[values(
        "_change_type",
        "_commit_version",
        "_commit_timestamp",
        "_CHANGE_TYPE",
        "_COMMIT_VERSION",
        "_COMMIT_TIMESTAMP"
    )]
    column_name: &str,
    #[values("none", "name", "id")] cm_mode: &str,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! { (StructField::nullable(column_name, DataType::STRING)) };
    let mut properties = vec![
        ("delta.feature.changeDataFeed", "supported"),
        ("delta.columnMapping.mode", cm_mode),
    ];
    if let Some(value) = cdf_enabled {
        properties.push(("delta.enableChangeDataFeed", value));
    }
    let result = helper.build_txn(
        create_table(&table_path, schema, "test", true).with_table_properties(properties),
        engine.as_ref(),
    );

    if let Some(expected_error) = expected_error {
        assert_result_error_with_message(result, expected_error);
    } else {
        let snapshot = helper
            .commit(result?, engine.as_ref(), &FileSystemCommitter, &state)?
            .unwrap_post_commit_snapshot();
        assert!(snapshot.schema().contains(column_name));
        assert_eq!(
            snapshot.table_properties().enable_change_data_feed,
            cdf_enabled.map(|v| v == "true")
        );
    }
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::name_cdf_enabled("name", true, Some("has physical name"))]
#[case::id_cdf_enabled("id", true, Some("has physical name"))]
#[case::none_cdf_enabled("none", true, None)]
#[case::name_cdf_supported_only("name", false, None)]
#[case::id_cdf_supported_only("id", false, None)]
#[case::none_cdf_supported_only("none", false, None)]
#[tokio::test]
async fn create_table_validates_cdf_reserved_physical_column_names(
    helper: impl TransactionTestHelper,
    #[case] cm_mode: &str,
    #[case] cdf_enabled: bool,
    #[case] expected_error: Option<&str>,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! {
        (StructField::nullable("value", DataType::STRING).with_metadata([
            (ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(), "_change_type"),
        ])),
    };
    let mut properties = vec![
        ("delta.feature.changeDataFeed", "supported"),
        ("delta.columnMapping.mode", cm_mode),
    ];
    if cdf_enabled {
        properties.push(("delta.enableChangeDataFeed", "true"));
    }
    let result = helper.build_txn(
        create_table(&table_path, schema, "test", true).with_table_properties(properties),
        engine.as_ref(),
    );

    if let Some(expected_error) = expected_error {
        assert_result_error_with_message(result, expected_error);
    } else {
        let snapshot = helper
            .commit(result?, engine.as_ref(), &FileSystemCommitter, &state)?
            .unwrap_post_commit_snapshot();
        let expected_physical_name =
            (cm_mode != "none").then(|| MetadataValue::String("_change_type".into()));
        assert_eq!(
            snapshot
                .schema()
                .field("value")
                .unwrap()
                .get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName),
            expected_physical_name.as_ref()
        );
    }
    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_create_table_with_user_domain_metadata(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let schema = simple_schema()?;

    // Create table with domainMetadata feature enabled
    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true)
            .with_table_properties([("delta.feature.domainMetadata", "supported")]),
        engine.as_ref(),
    )?;

    // Add user domain metadata during table creation
    let domain = "app.settings";
    let config = r#"{"version": 1, "enabled": true}"#;

    let post = helper
        .commit(
            txn.with_domain_metadata(domain.to_string(), config.to_string()),
            engine.as_ref(),
            &FileSystemCommitter,
            &state,
        )?
        .unwrap_post_commit_snapshot();

    // Load snapshot and verify domain metadata was persisted
    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());

    // Verify domainMetadata feature is enabled in protocol
    assert!(
        snapshot
            .table_configuration()
            .is_feature_supported(&TableFeature::DomainMetadata),
        "DomainMetadata feature should be enabled"
    );

    // Verify domain metadata string was persisted correctly
    let retrieved_config = snapshot
        .reader()
        .get_domain_metadata(domain, engine.as_ref())?;
    assert_eq!(
        retrieved_config,
        Some(config.to_string()),
        "Domain metadata should be persisted and retrievable"
    );

    // Parse and verify the JSON contents
    let parsed: Value =
        serde_json::from_str(retrieved_config.as_ref().unwrap()).map_err(KernelError::from)?;
    assert_eq!(parsed["version"], 1);
    assert_eq!(parsed["enabled"], true);

    // Verify non-existent domain returns None
    let missing = snapshot
        .reader()
        .get_domain_metadata("nonexistent.domain", engine.as_ref())?;
    assert!(missing.is_none(), "Non-existent domain should return None");

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_create_table_already_exists(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    // Create schema for a user profiles table
    let schema = schema_ref! {
        nullable "user_id": LONG,
        nullable "username": STRING,
        nullable "email": STRING,
        nullable "created_at": TIMESTAMP,
        nullable "is_active": BOOLEAN,
    };

    // Create table first time
    let txn = helper.build_txn(
        create_table(
            &table_path,
            schema.clone(),
            "UserManagementService/1.2.0",
            true,
        ),
        engine.as_ref(),
    )?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    // Try to create again - should fail at build time (table already exists)
    let result = helper.build_txn(
        create_table(
            &table_path,
            schema.clone(),
            "UserManagementService/1.2.0",
            true,
        ),
        engine.as_ref(),
    );

    assert!(matches!(
        result,
        Err(delta_kernel::Error::Delta(ref error))
            if error.condition() == delta_kernel::DeltaErrorCondition::DeltaTableAlreadyExists
                && error.parameters()[0].value() == table_path
                && matches!(std::error::Error::source(error).unwrap().downcast_ref::<KernelError>().unwrap().without_backtrace(),
                    KernelError::TableAlreadyExistsAtPath(path) if path == &table_path)
    ));

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_create_table_empty_schema_succeeds(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    // CREATE TABLE with no columns is a valid Delta operation; users may add columns
    // later via ALTER TABLE ADD COLUMN.
    let schema = schema_ref! {};

    let txn = helper.build_txn(
        create_table(&table_path, schema, "EmptySchemaApp/0.1.0", true),
        engine.as_ref(),
    )?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(snapshot.version(), 0);
    assert_eq!(snapshot.schema().num_fields(), 0);

    Ok(())
}

/// Checkpoints serialize the table schema into their parquet payload, so a zero-column
/// schema is a corner the writer can plausibly mishandle. This test creates an empty
/// table, checkpoints immediately, then reloads from scratch to confirm the schema
/// survives the round-trip across all column-mapping modes.
#[apply(test_all_txn_modes)]
#[case::no_cm(None)]
#[case::cm_name(Some("name"))]
#[case::cm_id(Some("id"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_create_table_empty_schema_checkpoint_round_trip(
    helper: impl TransactionTestHelper,
    #[case] cm_mode: Option<&str>,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;

    let schema = schema_ref! {};
    let mut builder = create_table(&table_path, schema, "EmptySchemaApp/0.1.0", true);
    if let Some(mode) = cm_mode {
        builder = builder.with_table_properties([("delta.columnMapping.mode", mode)]);
    }
    let txn = helper.build_txn(builder, engine.as_ref())?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let v0 = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let (_, _ckpt_snapshot) = v0.checkpoint(engine.as_ref(), None)?;

    let reloaded = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(reloaded.version(), 0);
    assert_eq!(reloaded.schema().num_fields(), 0);
    let max_id = reloaded
        .table_configuration()
        .metadata()
        .configuration()
        .get("delta.columnMapping.maxColumnId")
        .and_then(|v| v.parse::<i64>().ok());
    assert_eq!(max_id, cm_mode.map(|_| 0));

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::partitioned_empty(DataLayout::partitioned::<_, &str>([]), "at least one column")]
#[case::clustered_missing_column(DataLayout::clustered(["foo"]), "not found in schema")]
#[tokio::test]
async fn test_create_table_empty_schema_layout_errors(
    helper: impl TransactionTestHelper,
    #[case] layout: DataLayout,
    #[case] expected_err: &str,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let schema = schema_ref! {};
    let result = helper.build_txn(
        create_table(&table_path, schema, "EmptySchemaApp/0.1.0", true).with_data_layout(layout),
        engine.as_ref(),
    );

    assert_result_error_with_message(result, expected_err);

    Ok(())
}

fn top_level_non_null_schema() -> Arc<StructType> {
    schema_ref! {
        not_null "id": INTEGER,
        nullable "value": STRING,
    }
}

fn nested_non_null_schema() -> Arc<StructType> {
    schema_ref! {
        nullable "nested": {
            not_null "child": INTEGER,
        },
    }
}

/// CREATE TABLE with non-null columns succeeds and auto-enables the `invariants`
/// writer feature in the protocol. Delta-Spark treats non-null schema columns as
/// implicit invariants and requires the feature to be declared.
#[apply(test_all_txn_modes)]
#[case::top_level_non_null(top_level_non_null_schema())]
#[case::nested_non_null(nested_non_null_schema())]
fn test_create_table_with_non_null_columns_auto_enables_invariants(
    helper: impl TransactionTestHelper,
    #[case] schema: Arc<StructType>,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    let protocol = snapshot.table_configuration().protocol();
    assert!(
        protocol
            .writer_features()
            .is_some_and(|f| f.contains(&TableFeature::Invariants)),
        "Invariants feature should be auto-added to writer features for non-null schema"
    );
    // Invariants is writer-only; reader features should not contain it.
    assert!(
        !protocol
            .reader_features()
            .is_some_and(|f| f.contains(&TableFeature::Invariants)),
        "Invariants should not appear in reader features"
    );

    Ok(())
}

/// CREATE TABLE with `delta.feature.invariants=supported` + a non-null schema succeeds
/// and lands the feature in writerFeatures exactly once. Non-null columns auto-enable
/// the feature and the explicit signal also tries to enable it; both paths firing
/// together must not duplicate the entry. This also verifies users can pre-enable the
/// feature so a later ALTER TABLE ADD COLUMN NOT NULL does not need a protocol upgrade.
#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_create_table_with_invariants_feature_signal_allowed(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    // Non-null schema auto-enables Invariants; the feature signal also tries to add it.
    // Both code paths firing together must produce exactly one Invariants entry.
    let schema = top_level_non_null_schema();

    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true)
            .with_table_properties([("delta.feature.invariants", "supported")]),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    let protocol = snapshot.table_configuration().protocol();
    let writer_features = protocol
        .writer_features()
        .expect("writer features should be present");
    let invariants_count = writer_features
        .iter()
        .filter(|f| **f == TableFeature::Invariants)
        .count();
    assert_eq!(
        invariants_count, 1,
        "Invariants should appear exactly once in writerFeatures; got {invariants_count}"
    );
    assert!(
        !protocol
            .reader_features()
            .is_some_and(|f| f.contains(&TableFeature::Invariants)),
        "Invariants should not appear in readerFeatures (writer-only feature)"
    );

    Ok(())
}

/// CREATE TABLE rejects any schema with `delta.invariants` metadata annotations
/// because kernel cannot evaluate SQL expression invariants.
#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_create_table_rejects_delta_invariants_metadata(
    helper: impl TransactionTestHelper,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let mut field = StructField::nullable("x", DataType::INTEGER);
    field.metadata.insert(
        ColumnMetadataKey::Invariants.as_ref().into(),
        MetadataValue::String(r#"{"expression": {"expression": "x > 0"}}"#.to_string()),
    );
    let schema = schema_ref! { (field) };

    let result = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true),
        engine.as_ref(),
    );

    assert_result_error_with_message(result, "delta.invariants");

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::builder_metrics(false)]
#[case::transaction_metrics_replace_builder_metrics(true)]
#[tokio::test]
async fn test_create_table_log_actions(
    helper: impl TransactionTestHelper,
    #[case] replace_metrics_after_build: bool,
    #[values("AuditService/2.1.0", "")] engine_info: &str,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    // Create schema
    let schema = schema_ref! {
        nullable "user_id": LONG,
        nullable "action": STRING,
    };

    // Create table
    let mut txn = helper.build_txn(
        create_table(&table_path, schema, engine_info, true)
            .with_operation_parameters([("mode", Some("Create")), ("description", None)])
            .with_operation_metrics(if replace_metrics_after_build {
                [("staleMetric", Some("1"))]
            } else {
                [("numFiles", Some("0"))]
            }),
        engine.as_ref(),
    )?;
    if replace_metrics_after_build {
        txn = txn.with_operation_metrics([("numFiles", Some("0"))]);
    }
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    // Read the actual Delta log file
    let log_file_path = format!("{table_path}/_delta_log/00000000000000000000.json");
    let log_contents = std::fs::read_to_string(&log_file_path).expect("Failed to read log file");

    // Parse each line (each line is a separate JSON action)
    let actions: Vec<Value> = log_contents
        .lines()
        .map(|line| serde_json::from_str(line).expect("Failed to parse JSON"))
        .collect();

    // Verify we have exactly 3 actions: CommitInfo, Protocol, Metadata
    // CommitInfo is first to comply with ICT (In-Commit Timestamps) protocol requirements
    assert_eq!(
        actions.len(),
        3,
        "Expected 3 actions (commitInfo, protocol, metaData), found {}",
        actions.len()
    );

    // Verify CommitInfo action (first for ICT compliance)
    let commit_info_action = &actions[0];
    assert!(
        commit_info_action.get("commitInfo").is_some(),
        "First action should be commitInfo"
    );
    let commit_info = commit_info_action.get("commitInfo").unwrap();
    assert!(
        commit_info.get("timestamp").is_some(),
        "CommitInfo should have timestamp"
    );
    assert!(
        commit_info.get("engineInfo").is_some(),
        "CommitInfo should have engineInfo"
    );
    assert!(
        commit_info.get("operation").is_some(),
        "CommitInfo should have operation"
    );
    assert_eq!(
        commit_info["operation"], "CREATE TABLE",
        "Operation should be CREATE TABLE"
    );
    assert_eq!(
        commit_info["operationParameters"],
        serde_json::json!({"description": null, "mode": "Create"})
    );
    assert_eq!(
        commit_info["operationMetrics"],
        serde_json::json!({"numFiles": "0"})
    );

    // Verify Protocol action
    let protocol_action = &actions[1];
    assert!(
        protocol_action.get("protocol").is_some(),
        "Second action should be protocol"
    );
    let protocol = protocol_action.get("protocol").unwrap();
    assert_eq!(
        protocol["minReaderVersion"],
        TABLE_FEATURES_MIN_READER_VERSION
    );
    assert_eq!(
        protocol["minWriterVersion"],
        TABLE_FEATURES_MIN_WRITER_VERSION
    );

    // Verify Metadata action
    let metadata_action = &actions[2];
    assert!(
        metadata_action.get("metaData").is_some(),
        "Third action should be metaData"
    );
    let metadata = metadata_action.get("metaData").unwrap();
    assert!(metadata.get("id").is_some(), "Metadata should have id");
    assert!(
        metadata.get("schemaString").is_some(),
        "Metadata should have schemaString"
    );
    assert!(
        metadata.get("createdTime").is_some(),
        "Metadata should have createdTime"
    );

    // Additional CommitInfo verification (commit_info was already extracted from actions[0] above)
    assert_eq!(
        commit_info["engineInfo"], engine_info,
        "CommitInfo should contain the engine info we provided"
    );

    assert!(
        commit_info.get("txnId").is_some(),
        "CommitInfo should have txnId"
    );

    // Verify kernelVersion is present
    let kernel_version = commit_info.get("kernelVersion");
    assert!(
        kernel_version.is_some(),
        "CommitInfo should have kernelVersion"
    );
    assert!(
        kernel_version.unwrap().as_str().unwrap().starts_with("v"),
        "Kernel version should start with 'v'"
    );

    Ok(())
}

/// Helper to create a `CreateTableTransaction` for tests.
fn create_test_create_table_txn<M: TransactionTestHelper>(
    helper: &M,
) -> delta_kernel::Result<(
    Arc<impl delta_kernel::Engine>,
    CreateTableTransaction<M>,
    tempfile::TempDir,
)> {
    let (tempdir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "name": STRING,
    };
    let txn = helper.build_txn(
        create_table(&table_path, schema, "test_engine", true),
        engine.as_ref(),
    )?;
    Ok((engine, txn, tempdir))
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_create_table_txn_debug(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let (_engine, txn, _tempdir) = create_test_create_table_txn(&helper)?;
    let debug_str = format!("{txn:?}");
    assert!(
        debug_str.contains("Transaction") && debug_str.contains("create_table"),
        "Debug output should contain Transaction info: {debug_str}"
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
// ReaderWriter features (AlwaysIfSupported)
#[case(
    "vacuumProtocolCheck",
    TableFeature::VacuumProtocolCheck,
    true,
    true,
    false
)]
#[case("v2Checkpoint", TableFeature::V2Checkpoint, true, true, false)]
#[case("variantType", TableFeature::VariantType, true, true, false)]
#[case(
    "timestampNtz",
    TableFeature::TimestampWithoutTimezone,
    true,
    true,
    false
)]
// ReaderWriter features (EnabledIf -- feature signal alone does not enable)
#[case("variantShredding", TableFeature::VariantShredding, true, false, false)]
#[case("deletionVectors", TableFeature::DeletionVectors, true, false, false)]
#[case("typeWidening", TableFeature::TypeWidening, true, false, false)]
// WriterOnly features (EnabledIf -- feature signal alone does not enable)
#[case("appendOnly", TableFeature::AppendOnly, false, false, false)]
#[case("changeDataFeed", TableFeature::ChangeDataFeed, false, false, false)]
#[case("rowTracking", TableFeature::RowTracking, false, false, true)]
#[case("domainMetadata", TableFeature::DomainMetadata, false, true, true)]
#[case("collations", TableFeature::Collations, false, true, true)]
// WriterOnly features (AlwaysIfSupported)
#[case(
    "materializePartitionColumns",
    TableFeature::MaterializePartitionColumns,
    false,
    true,
    false
)]
fn test_create_table_with_feature_signal(
    helper: impl TransactionTestHelper,
    #[case] feature_name: &str,
    #[case] feature: TableFeature,
    #[case] is_reader_writer: bool,
    #[case] enabled_when_supported: bool,
    #[case] expects_domain_metadata: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let property_key = format!("delta.feature.{feature_name}");
    let txn = helper.build_txn(
        create_table(&table_path, simple_schema()?, "Test/1.0", true)
            .with_table_properties([(property_key.as_str(), "supported")]),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    let table_config = snapshot.table_configuration();
    assert_eq!(
        table_config.is_feature_supported(&TableFeature::DomainMetadata),
        expects_domain_metadata,
    );

    assert!(
        table_config.is_feature_supported(&feature),
        "{feature_name} should be supported"
    );
    assert_eq!(
        table_config.is_feature_enabled(&feature),
        enabled_when_supported,
        "{feature_name}: is_feature_enabled should be {enabled_when_supported}"
    );
    let protocol = table_config.protocol();
    assert!(
        protocol
            .writer_features()
            .is_some_and(|f| f.contains(&feature)),
        "{feature_name} should be in writer features"
    );
    if is_reader_writer {
        assert!(
            protocol
                .reader_features()
                .is_some_and(|f| f.contains(&feature)),
            "{feature_name} should be in reader features"
        );
    }

    Ok(())
}

#[apply(test_all_txn_modes)]
fn create_table_rejects_preview_feature_signals(
    helper: impl TransactionTestHelper,
    #[values(
        "collations-preview",
        "typeWidening-preview",
        "variantType-preview",
        "variantShredding-preview",
        "catalogOwned-preview",
        "adaptiveMetadata-preview"
    )]
    feature_name: &str,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let key = format!("delta.feature.{feature_name}");
    let result = helper.build_txn(
        create_table(&table_path, simple_schema()?, "Test/1.0", false)
            .with_table_properties([(key.as_str(), "supported")]),
        engine.as_ref(),
    );
    assert_result_error_with_message(
        result,
        &format!(
            "Enabling feature '{feature_name}' via '{key}' is not supported during CREATE TABLE"
        ),
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::plain(&[], DataLayout::None, false)]
#[case::row_tracking_property(&[("delta.enableRowTracking", "true")], DataLayout::None, true)]
#[case::row_tracking_dependency(&[("delta.enableIcebergCompatV3", "true")], DataLayout::None, true)]
#[case::clustered(&[], DataLayout::clustered(["id"]), true)]
#[case::deduplicated(
    &[("delta.feature.domainMetadata", "supported"), ("delta.enableRowTracking", "true")],
    DataLayout::clustered(["id"]),
    true
)]
fn create_resolves_domain_metadata_after_all_feature_selection(
    helper: impl TransactionTestHelper,
    #[case] properties: &[(&str, &str)],
    #[case] layout: DataLayout,
    #[case] expects_domain_metadata: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let txn = helper.build_txn(
        create_table(&table_path, simple_schema()?, "test", true)
            .with_table_properties(properties.iter().copied())
            .with_data_layout(layout),
        engine.as_ref(),
    )?;
    let snapshot = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();
    let features = snapshot
        .table_configuration()
        .protocol()
        .writer_features()
        .unwrap();
    assert_eq!(
        features
            .iter()
            .filter(|feature| **feature == TableFeature::DomainMetadata)
            .count(),
        usize::from(expects_domain_metadata),
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
fn test_create_table_with_variant_shredding_has_variant_feature(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! {
        nullable "id": INTEGER,
    };

    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true)
            .with_table_properties([("delta.feature.variantShredding", "supported")]),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    let protocol = snapshot.table_configuration().protocol();
    let reader_features = protocol
        .reader_features()
        .expect("reader features must be present");
    let writer_features = protocol
        .writer_features()
        .expect("writer features must be present");

    assert!(reader_features.contains(&TableFeature::VariantType));
    assert!(reader_features.contains(&TableFeature::VariantShredding));
    assert!(writer_features.contains(&TableFeature::VariantType));
    assert!(writer_features.contains(&TableFeature::VariantShredding));

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::v2("v2", true)]
#[case::classic("classic", false)]
fn test_create_table_checkpoint_policy_auto_enables_v2_checkpoint(
    helper: impl TransactionTestHelper,
    #[case] policy: &str,
    #[case] expect_v2_checkpoint: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let txn = helper.build_txn(
        create_table(&table_path, simple_schema()?, "Test/1.0", true)
            .with_table_properties([("delta.checkpointPolicy", policy)]),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    let table_config = snapshot.table_configuration();
    let protocol = table_config.protocol();

    assert_eq!(
        table_config.is_feature_supported(&TableFeature::V2Checkpoint),
        expect_v2_checkpoint,
        "checkpointPolicy={policy}: v2Checkpoint supported should be {expect_v2_checkpoint}"
    );
    assert_eq!(
        protocol
            .reader_features()
            .is_some_and(|f| f.contains(&TableFeature::V2Checkpoint)),
        expect_v2_checkpoint,
    );
    assert_eq!(
        protocol
            .writer_features()
            .is_some_and(|f| f.contains(&TableFeature::V2Checkpoint)),
        expect_v2_checkpoint,
    );

    Ok(())
}

#[apply(test_all_txn_modes)]
fn test_compound_retention_round_trips_after_create_and_update(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    // GIVEN: a location for a new Delta table
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    // WHEN: CREATE commits compound values for the log and deleted-file retention properties
    let txn = helper.build_txn(
        create_table(&table_path, simple_schema()?, "Test/1.0", true).with_table_properties([
            ("delta.logRetentionDuration", "interval 4 weeks 2 days"),
            (
                "delta.deletedFileRetentionDuration",
                "interval 7 days 1 hour",
            ),
        ]),
        engine.as_ref(),
    )?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    // THEN: the snapshot reads the sum of all components for each property
    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    let properties = snapshot.table_properties();
    assert_eq!(
        properties.log_retention_duration,
        Some(Duration::from_secs(30 * 86_400))
    );
    assert_eq!(
        properties.deleted_file_retention_duration,
        Some(Duration::from_secs(169 * 3_600))
    );

    // WHEN: ALTER TABLE commits a signed compound duration and a fractional duration
    let txn = helper.build_txn(
        snapshot
            .update_table(UpdateTableOperation::AlterTable, "Test/1.0", false)
            .with_table_properties_added([
                ("delta.deletedFileRetentionDuration", "8 DAYS -1 HOUR"),
                (
                    "delta.setTransactionRetentionDuration",
                    "1 minute 0.123456789 seconds",
                ),
            ]),
        engine.as_ref(),
    )?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    // THEN: the snapshot reads the signed sum and the fractional seconds at microsecond precision
    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    let properties = snapshot.table_properties();
    assert_eq!(
        properties.deleted_file_retention_duration,
        Some(Duration::from_secs(191 * 3_600))
    );
    assert_eq!(
        properties.set_transaction_retention_duration,
        Some(Duration::new(60, 123_456_000))
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
fn test_create_and_alter_reject_invalid_retention(
    helper: impl TransactionTestHelper,
    #[values(
        "delta.logRetentionDuration",
        "delta.deletedFileRetentionDuration",
        "delta.setTransactionRetentionDuration"
    )]
    key: &str,
) -> delta_kernel::Result<()> {
    // GIVEN: a malformed value and a location for a new table
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let value = "interval 7 days foo";
    let expected = ParseIntervalError::InvalidProperty {
        key: key.into(),
        value: value.into(),
        source: Box::new(ParseIntervalError::ParseIntError("foo".into())),
    };

    // WHEN: CREATE tries to set the property
    let create = helper.build_txn(
        create_table(&table_path, simple_schema()?, "Test/1.0", true)
            .with_table_properties([(key, value)]),
        engine.as_ref(),
    );

    // THEN: the error retains the property, raw value, and typed parser reason
    let error = create.expect_err("CREATE accepted an invalid retention interval");
    let Error::Kernel(kernel_error) = &error else {
        panic!("unexpected CREATE error: {error}");
    };
    let KernelError::ParseIntervalError(parse_error) = kernel_error.without_backtrace() else {
        panic!("unexpected CREATE error: {error}");
    };
    assert_eq!(parse_error, &expected);
    assert_eq!(
        parse_error.to_string(),
        format!(
            "Invalid value '{value}' for table property '{key}': Unable to parse 'foo' as a number"
        )
    );
    assert_eq!(
        StdError::source(parse_error)
            .expect("missing interval parser cause")
            .to_string(),
        "Unable to parse 'foo' as a number"
    );

    // WHEN: ALTER tries to set the property on a valid table
    let snapshot = create_table_and_load_snapshot(
        &helper,
        &table_path,
        simple_schema()?,
        engine.as_ref(),
        &[],
    )?;
    let alter = helper.build_txn(
        snapshot
            .update_table(UpdateTableOperation::AlterTable, "Test/1.0", false)
            .with_table_properties_added([(key, value)]),
        engine.as_ref(),
    );

    // THEN: ALTER exposes the same typed diagnostic
    let error = alter.expect_err("ALTER accepted an invalid retention interval");
    let Error::Kernel(kernel_error) = &error else {
        panic!("unexpected ALTER error: {error}");
    };
    let KernelError::ParseIntervalError(parse_error) = kernel_error.without_backtrace() else {
        panic!("unexpected ALTER error: {error}");
    };
    assert_eq!(parse_error, &expected);
    assert_eq!(
        parse_error.to_string(),
        format!(
            "Invalid value '{value}' for table property '{key}': Unable to parse 'foo' as a number"
        )
    );
    assert_eq!(
        StdError::source(parse_error)
            .expect("missing interval parser cause")
            .to_string(),
        "Unable to parse 'foo' as a number"
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::same_millisecond(1000, 1001, true)]
#[case::different_milliseconds(999, 1000, false)]
fn test_create_and_alter_retention_ordering_uses_whole_milliseconds(
    helper: impl TransactionTestHelper,
    #[case] log_micros: u64,
    #[case] deleted_micros: u64,
    #[case] accepted: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    // GIVEN: retention values that either share a millisecond or cross its boundary
    let (_create_dir, create_path, create_engine) = test_table_setup()?;
    let (_alter_dir, alter_path, alter_engine) = test_table_setup()?;
    let log = format!("interval {log_micros} microseconds");
    let deleted = format!("interval {deleted_micros} microseconds");
    let properties = [
        ("delta.logRetentionDuration", log.as_str()),
        ("delta.deletedFileRetentionDuration", deleted.as_str()),
    ];
    let assert_precision = |snapshot: &Snapshot| {
        assert_eq!(
            snapshot.table_properties().log_retention_duration,
            Some(Duration::from_micros(log_micros))
        );
        assert_eq!(
            snapshot.table_properties().deleted_file_retention_duration,
            Some(Duration::from_micros(deleted_micros))
        );
        assert_eq!(
            snapshot.metadata_configuration()["delta.logRetentionDuration"],
            log
        );
        assert_eq!(
            snapshot.metadata_configuration()["delta.deletedFileRetentionDuration"],
            deleted
        );
    };

    // WHEN: CREATE validates the pair
    let create = helper.build_txn(
        create_table(&create_path, simple_schema()?, "Test/1.0", true)
            .with_table_properties(properties),
        create_engine.as_ref(),
    );

    // THEN: ordering uses whole milliseconds while an accepted pair retains its full precision
    if accepted {
        let snapshot = helper
            .commit(
                create?,
                create_engine.as_ref(),
                &FileSystemCommitter,
                &state,
            )?
            .unwrap_post_commit_snapshot();
        assert_precision(snapshot.as_ref());
    } else {
        assert_result_error_with_message(create, "needs to be greater than or equal to");
    }

    // WHEN: ALTER applies the same pair to an independent table with default retention
    let snapshot = create_table_and_load_snapshot(
        &helper,
        &alter_path,
        simple_schema()?,
        alter_engine.as_ref(),
        &[],
    )?;
    let alter = helper.build_txn(
        snapshot
            .update_table(UpdateTableOperation::AlterTable, "Test/1.0", false)
            .with_table_properties_added(properties),
        alter_engine.as_ref(),
    );

    // THEN: ALTER enforces the same boundary without rounding the properties
    if accepted {
        let snapshot = helper
            .commit(alter?, alter_engine.as_ref(), &FileSystemCommitter, &state)?
            .unwrap_post_commit_snapshot();
        assert_precision(snapshot.as_ref());
    } else {
        assert_result_error_with_message(alter, "needs to be greater than or equal to");
    }
    Ok(())
}

#[apply(test_all_txn_modes)]
fn test_create_table_with_checkpoint_stats_properties(
    helper: impl TransactionTestHelper,
    #[values(true, false)] write_stats_as_json: bool,
    #[values(true, false)] write_stats_as_struct: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let json_val = write_stats_as_json.to_string();
    let struct_val = write_stats_as_struct.to_string();

    let txn = helper.build_txn(
        create_table(&table_path, simple_schema()?, "Test/1.0", true).with_table_properties([
            ("delta.checkpoint.writeStatsAsJson", json_val.as_str()),
            ("delta.checkpoint.writeStatsAsStruct", struct_val.as_str()),
        ]),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    let tp = snapshot.table_properties();
    assert_eq!(tp.checkpoint_write_stats_as_json, Some(write_stats_as_json));
    assert_eq!(
        tp.checkpoint_write_stats_as_struct,
        Some(write_stats_as_struct)
    );

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::zstd("zstd", ParquetCompressionCodec::Zstd)]
#[case::uncompressed("uncompressed", ParquetCompressionCodec::Uncompressed)]
#[case::none_alias("none", ParquetCompressionCodec::Uncompressed)]
#[case::snappy("snappy", ParquetCompressionCodec::Snappy)]
#[case::gzip("gzip", ParquetCompressionCodec::Gzip)]
#[case::lz4("lz4", ParquetCompressionCodec::Lz4)]
#[case::lz4_raw("lz4_raw", ParquetCompressionCodec::Lz4Raw)]
#[case::mixed_case("zStD", ParquetCompressionCodec::Zstd)]
#[case::uppercase("ZSTD", ParquetCompressionCodec::Zstd)]
#[case::uppercase_none_alias("NONE", ParquetCompressionCodec::Uncompressed)]
fn create_table_compression_codec_round_trips(
    helper: impl TransactionTestHelper,
    #[case] codec: &str,
    #[case] expected: ParquetCompressionCodec,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let property = "delta.parquet.compression.codec";
    let value = codec.to_string();

    let txn = helper.build_txn(
        create_table(&table_path, simple_schema()?, "test", true)
            .with_table_properties([(property, value.as_str())]),
        engine.as_ref(),
    )?;
    helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_committed();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(
        snapshot
            .table_configuration()
            .metadata()
            .configuration()
            .get(property),
        Some(&value)
    );
    let properties = snapshot.table_properties();
    assert_eq!(properties.parquet_compression_codec, Some(expected));
    assert_eq!(properties.compression_codec_or_default(), expected);
    assert!(!properties.unknown_properties.contains_key(property));

    Ok(())
}

#[apply(test_all_txn_modes)]
fn create_table_rejects_invalid_compression_codec(
    helper: impl TransactionTestHelper,
    #[values(
        "brotli", "BROTLI", "lzo", "LZO", "foobar", "FOOBAR", "", " zstd", "zstd "
    )]
    codec: &str,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let result = helper.build_txn(
        create_table(&table_path, simple_schema()?, "test", true)
            .with_table_properties([("delta.parquet.compression.codec", codec)]),
        engine.as_ref(),
    );

    assert_result_error_with_message(
        result,
        &format!("Invalid value '{codec}' for 'delta.parquet.compression.codec'"),
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
// ReaderWriter features
#[case("delta.enableDeletionVectors", TableFeature::DeletionVectors, true)]
#[case("delta.enableTypeWidening", TableFeature::TypeWidening, true)]
// WriterOnly features
#[case("delta.enableChangeDataFeed", TableFeature::ChangeDataFeed, false)]
#[case("delta.appendOnly", TableFeature::AppendOnly, false)]
#[case("delta.enableRowTracking", TableFeature::RowTracking, false)]
fn test_create_table_with_enablement_property(
    helper: impl TransactionTestHelper,
    #[case] property: &str,
    #[case] feature: TableFeature,
    #[case] is_reader_writer: bool,
    #[values(true, false)] expect_enabled: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let value = expect_enabled.to_string();

    let txn = helper.build_txn(
        create_table(&table_path, simple_schema()?, "Test/1.0", true)
            .with_table_properties([(property, value.as_str())]),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    let table_config = snapshot.table_configuration();

    assert_eq!(
        table_config.is_feature_supported(&feature),
        expect_enabled,
        "{property}={value}: feature supported should be {expect_enabled}"
    );
    assert_eq!(
        table_config.is_feature_enabled(&feature),
        expect_enabled,
        "{property}={value}: feature enabled should be {expect_enabled}"
    );
    let protocol = table_config.protocol();
    assert_eq!(
        protocol
            .writer_features()
            .is_some_and(|f| f.contains(&feature)),
        expect_enabled,
        "{property}={value}: in writer features should be {expect_enabled}"
    );
    if is_reader_writer {
        assert_eq!(
            protocol
                .reader_features()
                .is_some_and(|f| f.contains(&feature)),
            expect_enabled,
            "{property}={value}: in reader features should be {expect_enabled}"
        );
    }

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::without_cm(false)]
#[case::with_cm(true)]
fn test_create_table_special_char_column_name(
    helper: impl TransactionTestHelper,
    #[case] cm_enabled: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let schema = schema_ref! {
        nullable "valid_col": INTEGER,
        nullable "bad column": STRING,
    };

    let mut builder = create_table(&table_path, schema, "Test/1.0", true);
    if cm_enabled {
        builder = builder.with_table_properties([("delta.columnMapping.mode", "name")]);
    }
    let result = helper.build_txn(builder, engine.as_ref());

    if cm_enabled {
        let txn = result?;
        let post = helper
            .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
            .unwrap_post_commit_snapshot();

        let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
        assert_eq!(post.table_configuration(), snapshot.table_configuration());
        assert_eq!(snapshot.version(), 0);
        let field_names: Vec<_> = snapshot
            .schema()
            .fields()
            .map(|f| f.name().clone())
            .collect();
        assert!(
            field_names.contains(&"bad column".to_string()),
            "Schema should contain field 'bad column', got: {field_names:?}"
        );
    } else {
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("invalid character"),
            "Expected invalid character error, got: {err}"
        );
    }

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::known_feature("domainMetadata", true)]
#[case::unknown_feature("unknownFeature", false)]
fn invalid_feature_status_preserves_feature_validation_order(
    helper: impl TransactionTestHelper,
    #[case] feature: &str,
    #[case] known_feature: bool,
) -> delta_kernel::Result<()> {
    // GIVEN: a known or unknown feature with an invalid status.
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let key = format!("delta.feature.{feature}");
    // WHEN: the public create-table builder validates its properties.
    let error = helper
        .build_txn(
            create_table(&table_path, simple_schema()?, "test", true)
                .with_table_properties([(key.as_str(), "invalid")]),
            engine.as_ref(),
        )
        .unwrap_err();
    // THEN: unknown features are rejected before status validation.
    if !known_feature {
        let delta_kernel::Error::Kernel(error) = error else {
            panic!("expected Kernel error")
        };
        assert!(matches!(error.without_backtrace(), KernelError::Generic(_)));
        assert!(error.to_string().contains(&format!(
            "Enabling feature '{feature}' via '{key}' is not supported during CREATE TABLE"
        )));
        return Ok(());
    }
    // THEN: a known feature with an invalid status preserves the Generic cause in a Delta error.
    let delta_kernel::Error::Delta(error) = error else {
        panic!("expected Delta error")
    };
    assert_eq!(error.name(), "DELTA_UNSUPPORTED_FEATURE_STATUS");
    assert_eq!(error.sql_state(), Some("0AKDE"));
    assert_eq!(
        error
            .parameters()
            .iter()
            .map(|p| (p.name(), p.value()))
            .collect::<Vec<_>>(),
        [("feature", feature), ("status", "invalid")]
    );
    assert!(matches!(
        std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<KernelError>()
            .unwrap()
            .without_backtrace(),
        KernelError::Generic(_)
    ));
    Ok(())
}
