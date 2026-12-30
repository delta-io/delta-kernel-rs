use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, from_slice, json};
use tempfile::tempdir;
use test_utils::{
    TestAction, actions_to_string, add_commit, assert_result_error_with_message,
    delta_path_for_version,
};
use url::Url;

use crate::action_reconciliation::{
    ActionReconciliationIterator, ActionReconciliationIteratorState, DEFAULT_RETENTION_SECS,
    deleted_file_retention_timestamp_with_time,
};
use crate::actions::{
    Add, CheckpointMetadata, DOMAIN_METADATA_FIELD, DomainMetadata, Metadata, PROTOCOL_FIELD,
    Protocol, SET_TRANSACTION_FIELD, SetTransaction,
};
use crate::arrow::array::{
    Array, AsArray, Int64Array, MapArray, RecordBatch, StringArray, StructArray, create_array,
};
use crate::arrow::datatypes::{DataType, Field, Schema};
use crate::checkpoint::{
    CHECKPOINT_ACTIONS_SCHEMA_V2, CheckpointSpec, CheckpointWriter, LastCheckpointHintStats,
    SelectedCheckpointType, V2CheckpointOptions, create_last_checkpoint_data,
};
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use crate::engine::sync::SyncEngine;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::last_checkpoint_hint::LastCheckpointV2;
use crate::log_replay::HasSelectionVector;
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::memory::InMemory;
use crate::object_store::path::Path;
use crate::schema::{DataType as KernelDataType, StructField, schema_ref};
use crate::table_features::TableFeature;
use crate::transaction::UpdateTableOperation;
use crate::transaction::create_table::create_table;
use crate::unit_test_utils::{Action, string_array_to_engine_data};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::unit_test_utils::{
    adaptive_metadata_table_configuration, test_schema_flat_with_column_mapping,
};
pub(super) use crate::unit_test_utils::{create_add_action, create_remove_action};
use crate::{Engine, Error, FileMeta, KernelError, KernelResult, LogPath, Result, Snapshot};

fn checkpoint_engine(engine: SyncEngine, declarative: bool) -> DelegatingEngine {
    let engine = DelegatingEngine::new(Arc::new(engine));
    if declarative {
        engine
    } else {
        engine.without_plan_executor()
    }
}

fn checkpoint_batches(
    writer: &CheckpointWriter,
    engine: &SyncEngine,
    declarative: bool,
) -> KernelResult<Vec<RecordBatch>> {
    #[cfg(feature = "declarative-plans")]
    if declarative {
        return crate::unit_test_utils::plans::execute_plan(
            engine,
            writer.declarative_checkpoint_data_plan(engine)?,
        );
    }
    #[cfg(not(feature = "declarative-plans"))]
    let _ = declarative;
    writer
        .checkpoint_data(engine)?
        .map(|batch| batch?.apply_selection_vector()?.try_into_record_batch())
        .collect()
}

fn write_v1_checkpoint(
    snapshot: &Arc<Snapshot>,
    engine: &dyn Engine,
    declarative: bool,
) -> Result<()> {
    #[cfg(feature = "declarative-plans")]
    if declarative {
        return snapshot
            .clone()
            .create_checkpoint_writer(engine)?
            .write_declarative_checkpoint(engine);
    }
    #[cfg(not(feature = "declarative-plans"))]
    let _ = declarative;
    snapshot.checkpoint(engine, &CheckpointSpec::default())?;
    Ok(())
}

#[rstest::rstest]
#[case::default_retention(
    None,
    10_000_000 - (DEFAULT_RETENTION_SECS as i64 * 1_000)
)]
#[case::zero_retention(Some(Duration::from_secs(0)), 10_000_000)]
#[case::custom_retention(Some(Duration::from_secs(2_000)), 10_000_000 - 2_000_000)]
fn test_deleted_file_retention_timestamp(
    #[case] retention: Option<Duration>,
    #[case] expected_timestamp: i64,
) -> KernelResult<()> {
    let reference_time_secs = 10_000;
    let reference_time = Duration::from_secs(reference_time_secs);

    let result = deleted_file_retention_timestamp_with_time(retention, reference_time)?;
    assert_eq!(result, expected_timestamp);

    Ok(())
}

#[rstest::rstest]
#[case::equal_sizes(100, 100, true)]
#[case::writer_reported_less(100, 200, false)]
#[case::writer_reported_more(200, 100, false)]
fn test_verify_written_size(
    #[case] written_size: u64,
    #[case] observed_size: u64,
    #[case] expect_ok: bool,
) {
    let path = Url::parse("memory:///_delta_log/00000000000000000001.checkpoint.parquet").unwrap();
    let result = super::verify_written_size(&path, written_size, observed_size);
    if expect_ok {
        assert!(
            result.is_ok(),
            "expected Ok for equal sizes, got {result:?}"
        );
    } else {
        assert!(
            matches!(result, Err(crate::KernelError::Generic(_))),
            "expected KernelError::Generic for size mismatch, got {result:?}"
        );
    }
}

#[test]
fn test_create_checkpoint_metadata_batch() -> KernelResult<()> {
    let engine = SyncEngine::new();
    let snapshot_version = 7;
    let metadata = CheckpointMetadata::new(snapshot_version, /* tags */ None);
    let checkpoint_batch = CheckpointWriter::create_checkpoint_metadata_batch(
        &engine,
        &CHECKPOINT_ACTIONS_SCHEMA_V2,
        metadata,
    )?;
    assert!(checkpoint_batch.filtered_data.has_selected_rows());

    // Verify the underlying EngineData contains the expected fields
    let (underlying_data, _) = checkpoint_batch.filtered_data.into_parts();
    let arrow_engine_data = ArrowEngineData::try_from_engine_data(underlying_data)?;
    let record_batch = arrow_engine_data.record_batch();

    // Verify the schema has the expected fields
    let schema = record_batch.schema();
    assert!(
        schema.field_with_name("checkpointMetadata").is_ok(),
        "Schema should have checkpointMetadata field"
    );
    assert!(
        schema.field_with_name("add").is_ok(),
        "Schema should have add field"
    );
    assert!(
        schema.field_with_name("remove").is_ok(),
        "Schema should have remove field"
    );

    // Verify we have one row
    assert_eq!(record_batch.num_rows(), 1);

    // Verify the checkpointMetadata action carries the expected tags and version
    let checkpoint_metadata = record_batch
        .column_by_name("checkpointMetadata")
        .expect("Schema should have checkpointMetadata field")
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("checkpointMetadata must be a struct");
    let tags = checkpoint_metadata
        .column_by_name("tags")
        .expect("checkpointMetadata must carry a tags field");
    assert!(
        tags.as_any().downcast_ref::<MapArray>().is_some(),
        "tags must be a map"
    );
    assert!(tags.is_null(0), "tags should be written null");
    let version = checkpoint_metadata
        .column_by_name("version")
        .expect("checkpointMetadata must carry a version field")
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("version must be an int64");
    assert_eq!(version.value(0), snapshot_version);

    // Verify action counts
    assert_eq!(checkpoint_batch.actions_count, 1);
    assert_eq!(checkpoint_batch.add_actions_count, 0);

    Ok(())
}

#[test]
fn test_create_last_checkpoint_data() -> KernelResult<()> {
    let version = 10;
    let total_actions_counter = 100;
    let add_actions_counter = 75;
    let size_in_bytes: i64 = 1024 * 1024; // 1MB
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // Create last checkpoint metadata
    let last_checkpoint_batch = create_last_checkpoint_data(
        &engine,
        version,
        total_actions_counter,
        add_actions_counter,
        size_in_bytes,
    )?;

    // Verify the underlying EngineData contains the expected `LastCheckpointInfo` schema and data
    let arrow_engine_data = ArrowEngineData::try_from_engine_data(last_checkpoint_batch)?;
    let record_batch = arrow_engine_data.record_batch();

    // Build the expected RecordBatch
    let expected_schema = Arc::new(Schema::new(vec![
        Field::new("version", DataType::Int64, false),
        Field::new("size", DataType::Int64, false),
        Field::new("parts", DataType::Int64, true),
        Field::new("sizeInBytes", DataType::Int64, true),
        Field::new("numOfAddFiles", DataType::Int64, true),
    ]));
    let expected = RecordBatch::try_new(
        expected_schema,
        vec![
            create_array!(Int64, [version]),
            create_array!(Int64, [total_actions_counter]),
            create_array!(Int64, [None]),
            create_array!(Int64, [size_in_bytes]),
            create_array!(Int64, [add_actions_counter]),
        ],
    )
    .unwrap();

    assert_eq!(*record_batch, expected);
    Ok(())
}

/// TODO(#855): Merge copies and move to `test_utils`
/// Create an in-memory store and return the store and the URL for the store's _delta_log directory.
pub(crate) fn new_in_memory_store() -> (Arc<InMemory>, Url) {
    (
        Arc::new(InMemory::new()),
        Url::parse("memory:///")
            .unwrap()
            .join("_delta_log/")
            .unwrap(),
    )
}

/// TODO(#855): Merge copies and move to `test_utils`
/// Writes all actions to a _delta_log json commit file in the store.
/// This function formats the provided filename into the _delta_log directory.
pub(super) async fn write_commit_to_store(
    store: &Arc<InMemory>,
    actions: Vec<Action>,
    version: u64,
) -> KernelResult<()> {
    let json_lines: Vec<String> = actions
        .into_iter()
        .map(|action| serde_json::to_string(&action).expect("action to string"))
        .collect();
    let content = json_lines.join("\n");
    let commit_path = delta_path_for_version(version, "json");
    store.put(&commit_path, content.into()).await?;
    Ok(())
}

/// Create a Protocol action without v2Checkpoint feature support
fn create_basic_protocol_action() -> Action {
    Action::Protocol(
        Protocol::try_new_modern(TableFeature::EMPTY_LIST, TableFeature::EMPTY_LIST).unwrap(),
    )
}

/// Create a Protocol action with catalogManaged feature support. Per the Delta protocol,
/// catalogManaged depends on inCommitTimestamp.
fn create_catalog_managed_protocol_action() -> Action {
    Action::Protocol(
        Protocol::try_new_modern(["catalogManaged"], ["catalogManaged", "inCommitTimestamp"])
            .unwrap(),
    )
}

/// Create a Protocol action with v2Checkpoint feature support
pub(super) fn create_v2_checkpoint_protocol_action() -> Action {
    Action::Protocol(Protocol::try_new_modern(vec!["v2Checkpoint"], vec!["v2Checkpoint"]).unwrap())
}

/// Create a Metadata action with the given table configuration.
fn create_metadata_action_with_config(configuration: HashMap<String, String>) -> Action {
    Action::Metadata(
        Metadata::try_new(
            Some("test-table".into()),
            None,
            schema_ref! { nullable "value": INTEGER },
            vec![],
            0,
            configuration,
        )
        .unwrap(),
    )
}

/// Create a Metadata action with no configuration.
pub(super) fn create_metadata_action() -> Action {
    create_metadata_action_with_config(HashMap::new())
}

fn create_v2_checkpoint_metadata_action() -> Action {
    create_metadata_action_with_config(HashMap::from([(
        "delta.checkpointPolicy".into(),
        "v2".into(),
    )]))
}

fn try_finalize_checkpoint(
    writer: CheckpointWriter,
    engine: &dyn crate::Engine,
    metadata: &FileMeta,
    data_iter: ActionReconciliationIterator,
) -> KernelResult<()> {
    let state = data_iter.state();
    drop(data_iter);
    let state = Arc::into_inner(state).expect("no other Arc references");
    let last_checkpoint_stats = LastCheckpointHintStats::from_reconciliation_state(
        state,
        metadata.size,
        0, /* num_sidecars */
    )?;
    writer.finalize(engine, &last_checkpoint_stats)
}

/// Helper to verify the contents of the `_last_checkpoint` file
async fn assert_last_checkpoint_contents(
    store: &Arc<InMemory>,
    expected_version: u64,
    expected_size: u64,
    expected_num_add_files: u64,
    expected_size_in_bytes: u64,
) -> KernelResult<Value> {
    let last_checkpoint_data = read_last_checkpoint_file(store).await?;
    for (name, expected) in [
        ("version", expected_version),
        ("size", expected_size),
        ("sizeInBytes", expected_size_in_bytes),
        ("numOfAddFiles", expected_num_add_files),
    ] {
        assert_eq!(last_checkpoint_data[name], json!(expected), "{name}");
    }
    Ok(last_checkpoint_data)
}

/// Reads the `_last_checkpoint` file from storage
async fn read_last_checkpoint_file(store: &Arc<InMemory>) -> KernelResult<Value> {
    let path = Path::from("_delta_log/_last_checkpoint");
    let data = store.get(&path).await?;
    let byte_data = data.bytes().await?;
    Ok(from_slice(&byte_data)?)
}

/// Tests the `checkpoint()` API with:
/// - A table that does not support v2Checkpoint
/// - No version specified (latest version is used)
#[tokio::test]
async fn test_v1_checkpoint_latest_version_by_default() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // 1st commit: adds `fake_path_1`
    write_commit_to_store(
        &store,
        vec![create_add_action_with_stats("fake_path_1", 10)],
        0,
    )
    .await?;

    // 2nd commit: adds `fake_path_2` & removes `fake_path_1`
    write_commit_to_store(
        &store,
        vec![
            create_add_action_with_stats("fake_path_2", 20),
            create_remove_action("fake_path_1"),
        ],
        1,
    )
    .await?;

    // 3rd commit: metadata & protocol actions
    // Protocol action does not include the v2Checkpoint reader/writer feature.
    write_commit_to_store(
        &store,
        vec![create_metadata_action(), create_basic_protocol_action()],
        2,
    )
    .await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;

    // Verify the checkpoint file path is the latest version by default.
    assert_eq!(
        writer.checkpoint_path()?,
        Url::parse("memory:///_delta_log/00000000000000000002.checkpoint.parquet")
            .map_err(KernelError::from)?
    );

    let result = writer.checkpoint_data(&engine)?;
    let mut data_iter = result;
    // The first batch should be the metadata and protocol actions.
    let batch = data_iter.next().unwrap()?;
    assert_eq!(batch.selection_vector(), &[true, true]);

    // The second batch should include both the add action and the remove action
    let batch = data_iter.next().unwrap()?;
    assert_eq!(batch.selection_vector(), &[true, true]);

    // The third batch should not be included as the selection vector does not
    // contain any true values, as the file added is removed in a following commit.
    assert!(data_iter.next().is_none());

    // Finalize and verify checkpoint metadata
    let size_in_bytes = 10;
    let metadata = FileMeta {
        location: Url::parse("memory:///fake_path_2").map_err(KernelError::from)?,
        last_modified: 0,
        size: size_in_bytes,
    };
    try_finalize_checkpoint(writer, &engine, &metadata, data_iter)?;
    // Asserts the checkpoint file contents:
    // - version: latest version (2)
    // - size: 1 metadata + 1 protocol + 1 add action + 1 remove action
    // - numOfAddFiles: 1 add file from 2nd commit (fake_path_2)
    // - sizeInBytes: passed to finalize (10)
    let last_checkpoint_hint =
        assert_last_checkpoint_contents(&store, 2, 4, 1, size_in_bytes).await?;
    assert!(last_checkpoint_hint.get("v2Checkpoint").is_none());

    Ok(())
}

/// Tests the `checkpoint()` API with:
/// - A table that does not support v2Checkpoint
/// - A specific version specified (version 0)
#[tokio::test]
async fn test_v1_checkpoint_specific_version() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // 1st commit (version 0) - metadata and protocol actions
    // Protocol action does not include the v2Checkpoint reader/writer feature.
    write_commit_to_store(
        &store,
        vec![create_basic_protocol_action(), create_metadata_action()],
        0,
    )
    .await?;

    // 2nd commit (version 1) - add actions
    write_commit_to_store(
        &store,
        vec![
            create_add_action_with_stats("file1.parquet", 100),
            create_add_action_with_stats("file2.parquet", 200),
        ],
        1,
    )
    .await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    // Specify version 0 for checkpoint
    let snapshot = Snapshot::builder_for(table_root)
        .at_version(0)
        .build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;

    // Verify the checkpoint file path is the specified version.
    assert_eq!(
        writer.checkpoint_path()?,
        Url::parse("memory:///_delta_log/00000000000000000000.checkpoint.parquet")
            .map_err(KernelError::from)?
    );

    let result = writer.checkpoint_data(&engine)?;
    let mut data_iter = result;
    // The first batch should be the metadata and protocol actions.
    let batch = data_iter.next().unwrap()?;
    assert_eq!(batch.selection_vector(), &[true, true]);

    // No more data should exist because we only requested version 0
    assert!(data_iter.next().is_none());

    // Finalize and verify checkpoint metadata
    let size_in_bytes = 10;
    let metadata = FileMeta {
        location: Url::parse("memory:///fake_path_2").map_err(KernelError::from)?,
        last_modified: 0,
        size: size_in_bytes,
    };
    try_finalize_checkpoint(writer, &engine, &metadata, data_iter)?;
    // Asserts the checkpoint file contents:
    // - version: specified version (0)
    // - size: 1 metadata + 1 protocol
    // - numOfAddFiles: no add files in version 0
    // - sizeInBytes: passed to finalize (10)
    assert_last_checkpoint_contents(&store, 0, 2, 0, size_in_bytes).await?;

    Ok(())
}

#[tokio::test]
async fn test_finalize_errors_if_checkpoint_data_iterator_is_not_exhausted() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // 1st commit (version 0) - metadata and protocol actions
    write_commit_to_store(
        &store,
        vec![create_basic_protocol_action(), create_metadata_action()],
        0,
    )
    .await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let snapshot = Snapshot::builder_for(table_root)
        .at_version(0)
        .build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let data_iter = writer.checkpoint_data(&engine)?;

    /* The returned data iterator has batches that we do not consume */

    // Attempting to build LastCheckpointHintStats from a non-exhausted state should fail
    let state = data_iter.state();
    drop(data_iter);
    let state = Arc::into_inner(state).expect("no other Arc references");
    let err = LastCheckpointHintStats::from_reconciliation_state(
        state, 0, /* size_in_bytes */
        0, /* num_sidecars */
    )
    .expect_err("from_reconciliation_state should fail on non-exhausted iterator");
    assert!(
        err.to_string()
            .contains("reconciliation iterator must be fully consumed")
    );

    Ok(())
}

#[rstest::rstest]
#[case::at_limit(0, true)]
#[case::over_limit(1, false)]
fn sidecar_schema_tag_length_limit(
    #[case] excess: usize,
    #[case] expect_schema: bool,
) -> KernelResult<()> {
    // GIVEN: A non-ASCII field name so the JSON byte and UTF-16 lengths differ.
    let schema_with_name = |name: String| {
        crate::schema::StructType::try_new([StructField::nullable(name, KernelDataType::LONG)])
    };
    let name = "é".to_owned();
    let base_length = serde_json::to_string(&schema_with_name(name.clone())?)?
        .encode_utf16()
        .count();
    let padding = super::MAX_SIDECAR_SCHEMA_LENGTH + excess - base_length;
    let schema = schema_with_name(name + &"x".repeat(padding))?;

    // WHEN: The writer prepares the optional tag.
    let tag = super::sidecar_schema_tag(&schema)?;

    // THEN: The exact limit is inclusive.
    assert_eq!(tag.is_some(), expect_schema);
    Ok(())
}

#[test]
fn test_hint_validates_exhaustion_before_sidecar_count() {
    let err = LastCheckpointHintStats::from_reconciliation_state(
        ActionReconciliationIteratorState::default(),
        0,        /* size_in_bytes */
        u64::MAX, /* num_sidecars */
    )
    .unwrap_err();
    assert!(
        matches!(err.without_backtrace(), KernelError::CheckpointWrite(msg)
        if msg.contains("reconciliation iterator must be fully consumed"))
    );
}

#[test]
fn test_last_checkpoint_hint_rejects_checkpoint_metadata_overflow() {
    let state = ActionReconciliationIteratorState::new_exhausted(
        i64::MAX - 1, /* actions_count */
        0,            /* add_actions_count */
    );
    let err = LastCheckpointHintStats::from_reconciliation_state_with_checkpoint_metadata(
        state, 0, /* size_in_bytes */
        1, /* num_sidecars */
        1, /* num_checkpoint_metadata_actions */
    )
    .unwrap_err();
    assert!(
        matches!(err.without_backtrace(), KernelError::CheckpointWrite(msg)
        if msg.contains("checkpoint action count overflowed i64")
            && msg.contains("num_sidecars=1, checkpointMetadata=1"))
    );
}

#[test]
fn test_last_checkpoint_hint_stats_with_nonzero_num_sidecars() -> KernelResult<()> {
    let state = ActionReconciliationIteratorState::new_exhausted(5, 2);
    let stats = LastCheckpointHintStats::from_reconciliation_state(state, 100, 3)?;
    assert_eq!(stats.num_actions, 8); // 5 reconciled + 3 sidecar actions
    assert_eq!(stats.size_in_bytes, 100);
    assert_eq!(stats.num_of_add_files, 2); // sidecar actions do not bump this
    Ok(())
}

#[rstest::rstest]
#[case::num_sidecars_exceeds_i64(
    0,
    0,
    0,
    u64::MAX,
    "num_sidecars 18446744073709551615 exceeds i64"
)]
#[case::actions_count_overflow(
    i64::MAX,
    0,
    0,
    1,
    "checkpoint action count overflowed i64: reconciled=9223372036854775807, num_sidecars=1"
)]
#[case::size_precedes_sidecar_count(
    0,
    0,
    u64::MAX,
    u64::MAX,
    "size_in_bytes 18446744073709551615 exceeds i64"
)]
#[case::size_in_bytes_exceeds_i64(
    0,
    0,
    u64::MAX,
    0,
    "size_in_bytes 18446744073709551615 exceeds i64"
)]
fn test_last_checkpoint_hint_stats_rejects_invalid_input(
    #[case] actions_count: i64,
    #[case] add_actions_count: i64,
    #[case] size_in_bytes: u64,
    #[case] num_sidecars: u64,
    #[case] expected_err_substring: &str,
) {
    let state = ActionReconciliationIteratorState::new_exhausted(actions_count, add_actions_count);
    let err =
        LastCheckpointHintStats::from_reconciliation_state(state, size_in_bytes, num_sidecars)
            .expect_err("invalid input must error");
    assert!(
        err.to_string().contains(expected_err_substring),
        "error should mention {expected_err_substring}, got: {err}"
    );
}

/// Tests the `checkpoint()` API with:
/// - A table that does supports v2Checkpoint
/// - No version specified (latest version is used)
#[tokio::test]
async fn test_v2_checkpoint_supported_table() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // 1st commit: adds `fake_path_2` & removes `fake_path_1`
    write_commit_to_store(
        &store,
        vec![
            create_add_action_with_stats("fake_path_2", 50),
            create_remove_action("fake_path_1"),
        ],
        0,
    )
    .await?;

    // 2nd commit: metadata & protocol actions
    // Protocol action includes the v2Checkpoint reader/writer feature.
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
        ],
        1,
    )
    .await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;

    // Verify the checkpoint file path is the latest version by default.
    assert_eq!(
        writer.checkpoint_path()?,
        Url::parse("memory:///_delta_log/00000000000000000001.checkpoint.parquet")
            .map_err(KernelError::from)?
    );

    let result = writer.checkpoint_data(&engine)?;
    let mut data_iter = result;
    // The first batch should be the metadata and protocol actions.
    let batch = data_iter.next().unwrap()?;
    assert_eq!(batch.selection_vector(), &[true, true]);

    // The second batch should include both the add action and the remove action
    let batch = data_iter.next().unwrap()?;
    assert_eq!(batch.selection_vector(), &[true, true]);

    // The third batch should be the CheckpointMetaData action.
    let batch = data_iter.next().unwrap()?;
    // According to the new contract, with_all_rows_selected creates an empty selection vector
    assert_eq!(batch.selection_vector(), &[] as &[bool]);
    assert!(batch.has_selected_rows());

    // No more data should exist
    assert!(data_iter.next().is_none());

    // Finalize and verify checkpoint metadata
    let size_in_bytes = 10;
    let metadata = FileMeta {
        location: Url::parse("memory:///fake_path_2").map_err(KernelError::from)?,
        last_modified: 0,
        size: size_in_bytes,
    };
    try_finalize_checkpoint(writer, &engine, &metadata, data_iter)?;
    // Asserts the checkpoint file contents:
    // - version: latest version (1)
    // - size: 1 metadata + 1 protocol + 1 add action + 1 remove action + 1 checkpointMetadata
    // - numOfAddFiles: 1 add file from version 0
    // - sizeInBytes: passed to finalize (10)
    let last_checkpoint_hint =
        assert_last_checkpoint_contents(&store, 1, 5, 1, size_in_bytes).await?;
    assert!(last_checkpoint_hint.get("v2Checkpoint").is_none());

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn classic_sidecar_checkpoint_keeps_flat_hint_totals() -> Result<()> {
    // GIVEN: A V2 table with one Add.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let protocol = create_v2_checkpoint_protocol_action();
    write_commit_to_store(
        &store,
        vec![
            protocol,
            create_v2_checkpoint_metadata_action(),
            create_add_action("a.parquet"),
        ],
        0, /* version */
    )
    .await?;
    // WHEN: The public writer creates a classic root and one sidecar.
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(None));
    snapshot.checkpoint(&engine, &spec)?;

    // THEN: The flat hint matches the root and retains all five actions after reload.
    let hint_json = read_last_checkpoint_file(&store).await?;
    assert!(hint_json.get("v2Checkpoint").is_none());
    let reloaded = Snapshot::builder_for("memory:///").build(&engine)?;
    let last_checkpoint_hint = reloaded.log_segment().checkpoint_hint().unwrap();
    assert_eq!(last_checkpoint_hint.size(), 5);
    assert_eq!(last_checkpoint_hint.raw_num_add_files(), Some(1));
    Ok(())
}

fn write_uuid_sidecar_checkpoint(
    writer: CheckpointWriter,
    engine: &dyn Engine,
) -> KernelResult<FileMeta> {
    let root = crate::path::ParsedLogPath::new_uuid_parquet_checkpoint(
        writer.snapshot.table_root(),
        writer.snapshot.version(),
    )?;
    let info = writer.write_sidecar_checkpoint_at(
        engine,
        1, /* file_actions_per_sidecar_hint */
        Default::default(),
        root,
    )?;
    writer.write_last_checkpoint(engine, &info.last_checkpoint_stats, info.v2_checkpoint)?;
    Ok(info.file_meta)
}

#[tokio::test]
async fn last_checkpoint_hint_matches_written_root_and_sidecars() -> Result<()> {
    // GIVEN: Unsorted transactions and domains, followed by updates and a removal.
    let (store, log_root) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let protocol = Protocol::try_new_modern(["v2Checkpoint"], ["v2Checkpoint", "domainMetadata"])?;
    let metadata = create_v2_checkpoint_metadata_action();
    let expected_metadata = json!(metadata);
    let mut initial_actions = vec![
        Action::Protocol(protocol.clone()),
        metadata,
        create_add_action("one.parquet"),
    ];
    for key in [
        "settings", "retired", "metrics", "billing", "audit", "alerts",
    ] {
        initial_actions.push(Action::DomainMetadata(DomainMetadata::new(
            key.into(),
            "{}".into(),
        )));
    }
    for app_id in ["reports", "metrics", "billing", "app", "analytics"] {
        initial_actions.push(Action::Txn(SetTransaction::new(
            app_id.into(),
            1,
            None, /* last_updated */
        )));
    }
    write_commit_to_store(&store, initial_actions, 0 /* version */).await?;
    let latest_txn = SetTransaction::new("app".into(), 2, Some(123));
    let settings_domain = DomainMetadata::new("settings".into(), r#"{"key":"value"}"#.into());
    write_commit_to_store(
        &store,
        vec![
            Action::DomainMetadata(DomainMetadata::remove("retired".into(), "{}".into())),
            Action::DomainMetadata(settings_domain.clone()),
            Action::Txn(latest_txn.clone()),
            create_remove_action("two.parquet"),
        ],
        1, /* version */
    )
    .await?;
    let snapshot = Snapshot::builder_for("memory:///").build(engine.as_ref())?;
    let writer = snapshot.create_checkpoint_writer(engine.as_ref())?;

    // WHEN: The writer splits the two commits into separate sidecars and publishes its hint.
    let counting_engine = CountingEngine::new(engine.clone());
    let root_file = write_uuid_sidecar_checkpoint(writer, &counting_engine)?;

    // THEN: The only storage calls are the three verification heads and the hint put.
    assert_eq!(counting_engine.storage.op_count(), 4);
    assert_eq!(
        counting_engine.parquet.op_count(),
        3,
        "only the three writes"
    );
    let hint_json = read_last_checkpoint_file(&store).await?;
    assert_eq!(hint_json["version"], 1);
    // Thirteen non-file actions, two file actions and two sidecar references.
    assert_eq!(hint_json["size"], 17);
    assert_eq!(hint_json["numOfAddFiles"], 1);
    assert!(hint_json.get("checksum").is_none());
    for field in ["tags", "parts", "checkpointSchema"] {
        assert_eq!(hint_json.get(field), Some(&Value::Null), "{field}");
    }

    let v2_checkpoint = &hint_json["v2Checkpoint"];
    let root = crate::path::ParsedLogPath::new(root_file).unwrap();
    assert_eq!(root.file_type, crate::path::LogPathFileType::UuidCheckpoint);
    assert_eq!(v2_checkpoint["path"], root.filename);
    assert_eq!(v2_checkpoint["sizeInBytes"], root.location.size);
    assert_eq!(
        v2_checkpoint["modificationTime"],
        root.location.last_modified
    );
    let sidecar_files = v2_checkpoint["sidecarFiles"].as_array().unwrap();
    assert_eq!(sidecar_files.len(), 2);
    assert_ne!(sidecar_files[0]["path"], sidecar_files[1]["path"]);
    let mut sidecar_bytes = 0;
    for sidecar_file in sidecar_files {
        let sidecar_path = sidecar_file["path"].as_str().unwrap();
        assert!(!sidecar_path.contains('/'));
        let sidecar_url = log_root.join(&format!("_sidecars/{sidecar_path}")).unwrap();
        let sidecar_metadata = engine.storage_handler().head(&sidecar_url)?;
        assert_eq!(sidecar_file["sizeInBytes"], sidecar_metadata.size);
        assert_eq!(
            sidecar_file["modificationTime"],
            sidecar_metadata.last_modified
        );
        assert_eq!(sidecar_file.get("tags"), Some(&Value::Null));
        sidecar_bytes += sidecar_metadata.size;
    }
    assert_eq!(hint_json["sizeInBytes"], root.location.size + sidecar_bytes);

    // THEN: The hint groups actions by type and sorts transactions and domains by key.
    let non_file_actions = v2_checkpoint["nonFileActions"].as_array().unwrap();
    assert_eq!(non_file_actions.len(), 13);
    assert_eq!(non_file_actions[0], json!({"protocol": protocol}));
    assert_eq!(non_file_actions[1], expected_metadata);
    let transactions = &non_file_actions[2..7];
    let domains = &non_file_actions[7..12];
    assert_eq!(
        transactions
            .iter()
            .map(|row| row["txn"]["appId"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["analytics", "app", "billing", "metrics", "reports"]
    );
    assert_eq!(
        domains
            .iter()
            .map(|row| row["domainMetadata"]["domain"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["alerts", "audit", "billing", "metrics", "settings"]
    );
    // The newer app transaction and settings domain replace their earlier versions.
    assert_eq!(transactions[1], json!({"txn": latest_txn}));
    assert_eq!(domains[4], json!({"domainMetadata": settings_domain}));
    let checkpoint_metadata = &non_file_actions[12]["checkpointMetadata"];
    assert_eq!(checkpoint_metadata["version"], 1);
    let checkpoint_tags = &checkpoint_metadata["tags"];
    assert_eq!(checkpoint_tags.as_object().unwrap().len(), 4);
    assert_eq!(checkpoint_tags["numOfAddFiles"], "1");
    assert_eq!(checkpoint_tags["sidecarNumActions"], "2");
    assert_eq!(
        checkpoint_tags["sidecarSizeInBytes"],
        sidecar_bytes.to_string()
    );
    let sidecar_schema: crate::schema::StructType =
        serde_json::from_str(checkpoint_tags["sidecarFileSchema"].as_str().unwrap()).unwrap();
    assert_eq!(
        sidecar_schema.field_names().collect::<Vec<_>>(),
        ["add", "remove"]
    );
    Ok(())
}

#[rstest::rstest]
#[case::empty(0, 3)]
#[case::at_limits(30, 30)]
#[case::omit_sidecars(31, 30)]
#[case::omit_actions(30, 31)]
#[case::omit_both(31, 31)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn last_checkpoint_hint_omits_oversized_lists_independently(
    #[case] num_sidecars: usize,
    #[case] num_non_file_actions: usize,
) -> Result<()> {
    // GIVEN: Protocol, metadata, and checkpointMetadata count toward the non-file limit.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let mut initial_actions = vec![
        create_v2_checkpoint_protocol_action(),
        create_metadata_action(),
    ];
    for app_id in 0..num_non_file_actions - 3 {
        initial_actions.push(Action::Txn(SetTransaction::new(
            format!("app-{app_id}"),
            1,
            None, /* last_updated */
        )));
    }
    write_commit_to_store(&store, initial_actions, 0).await?;
    for version in 1..=num_sidecars {
        write_commit_to_store(
            &store,
            vec![create_add_action(&format!("{version}.parquet"))],
            version as u64,
        )
        .await?;
    }

    // WHEN: Each add batch produces one sidecar.
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    write_uuid_sidecar_checkpoint(snapshot.create_checkpoint_writer(&engine)?, &engine)?;

    // THEN: Oversized fields disappear entirely while the totals still include every action.
    let hint_json = read_last_checkpoint_file(&store).await?;
    assert_eq!(hint_json["size"], num_non_file_actions + 2 * num_sidecars);
    let v2_checkpoint = &hint_json["v2Checkpoint"];
    for (field_name, num_entries) in [
        ("sidecarFiles", num_sidecars),
        ("nonFileActions", num_non_file_actions),
    ] {
        assert_eq!(
            v2_checkpoint
                .get(field_name)
                .map(|list| list.as_array().unwrap().len()),
            (num_entries <= 30).then_some(num_entries),
            "{field_name}"
        );
    }

    // WHEN: A fresh snapshot selects the same UUID root.
    let reloaded_snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let segment = reloaded_snapshot.log_segment();

    // THEN: Replay accepts this UUID hint, including each list that fits.
    let last_checkpoint_hint = segment.checkpoint_hint().unwrap();
    let v2_checkpoint = last_checkpoint_hint.v2_checkpoint.as_ref().unwrap();
    assert_eq!(v2_checkpoint.sidecar_files.is_some(), num_sidecars <= 30);
    assert_eq!(
        v2_checkpoint.non_file_actions.is_some(),
        num_non_file_actions <= 30
    );
    assert_eq!(
        segment.checkpoint_hint_sidecars().is_some(),
        num_sidecars <= 30
    );

    // The scheduling API reads the matching hint independently of replay.
    let last_checkpoint_hint = reloaded_snapshot
        .reader()
        .get_last_checkpoint_hint(&engine)?
        .unwrap();
    assert_eq!(
        last_checkpoint_hint.estimated_num_sidecars(),
        (num_non_file_actions <= 30 || num_sidecars <= 30).then_some(num_sidecars)
    );
    assert_eq!(last_checkpoint_hint.size, hint_json["size"]);
    assert_eq!(
        last_checkpoint_hint.num_of_add_files,
        Some(num_sidecars as i64)
    );
    assert_eq!(
        last_checkpoint_hint.size_in_bytes,
        hint_json["sizeInBytes"].as_i64()
    );
    Ok(())
}

#[test]
fn last_checkpoint_hint_rejects_missing_root_actions() -> KernelResult<()> {
    // GIVEN: A missing sidecar batch is valid, but a row with no action is malformed.
    assert_eq!(LastCheckpointV2::collect_sidecars(None)?, Some(vec![]));
    let empty_row = SyncEngine::new().json_handler().parse_json(
        string_array_to_engine_data(StringArray::from(vec!["{}"])),
        CHECKPOINT_ACTIONS_SCHEMA_V2.clone(),
    )?;
    // WHEN: Each collector decodes the all-null row.
    let sidecars = LastCheckpointV2::collect_sidecars(Some(empty_row.as_ref()));
    let checkpoint_metadata = CheckpointMetadata::new(0, None /* tags */);
    let non_file_actions =
        LastCheckpointV2::collect_non_file_actions(&[empty_row], &checkpoint_metadata);

    // THEN: Both collectors report an internal error identifying the missing action.
    assert!(matches!(
        sidecars.as_ref().unwrap_err().without_backtrace(),
        KernelError::InternalError(_)
    ));
    assert_result_error_with_message(sidecars, "missing sidecar path in checkpoint root");
    assert!(matches!(
        non_file_actions.as_ref().unwrap_err().without_backtrace(),
        KernelError::InternalError(_)
    ));
    assert_result_error_with_message(non_file_actions, "unrecognized non-file checkpoint action");
    Ok(())
}

#[test]
fn last_checkpoint_hint_preserves_null_map_handling() -> KernelResult<()> {
    // GIVEN: An engine batch with relaxed map nullability and a null configuration entry.
    let non_file_action_schema = schema_ref! {
        (&PROTOCOL_FIELD),
        nullable "metaData": {
            not_null "id": STRING,
            nullable "name": STRING,
            nullable "description": STRING,
            not_null "format": {
                not_null "provider": STRING,
                nullable "options": { STRING => nullable STRING },
            },
            not_null "schemaString": STRING,
            not_null "partitionColumns": [ not_null STRING ],
            nullable "createdTime": LONG,
            nullable "configuration": { STRING => nullable STRING },
        },
        (&SET_TRANSACTION_FIELD),
        (&DOMAIN_METADATA_FIELD),
    };
    let mut metadata_row = json!(create_metadata_action());
    metadata_row["metaData"]["format"]["options"] = Value::Null;
    metadata_row["metaData"]["configuration"] = json!({"keep": "value", "ignored": null});
    let metadata_batch = SyncEngine::new().json_handler().parse_json(
        string_array_to_engine_data(StringArray::from(vec![metadata_row.to_string()])),
        non_file_action_schema,
    )?;

    // WHEN: The writer collects the root's non-file actions.
    let checkpoint_metadata = CheckpointMetadata::new(0, None /* tags */);
    let non_file_actions =
        LastCheckpointV2::collect_non_file_actions(&[metadata_batch], &checkpoint_metadata)?
            .unwrap();

    // THEN: The hint uses the same map defaults and null handling as metadata replay.
    metadata_row["metaData"]["format"]["options"] = json!({});
    metadata_row["metaData"]["configuration"] = json!({"keep": "value"});
    assert_eq!(
        json!(non_file_actions),
        json!([metadata_row, {"checkpointMetadata": checkpoint_metadata}])
    );
    Ok(())
}

#[rstest::rstest]
#[case::one_sidecar(1)]
#[case::many_sidecars(31)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn last_checkpoint_hint_tracks_the_selected_sidecar_checkpoint(
    #[case] num_add_commits: u64,
) -> crate::Result<()> {
    // GIVEN: Each commit after version zero adds one file. Each file gets its own sidecar.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_commit_to_store(
        &store,
        vec![
            create_v2_checkpoint_protocol_action(),
            create_v2_checkpoint_metadata_action(),
        ],
        0, /* version */
    )
    .await?;
    for version in 1..=num_add_commits {
        write_commit_to_store(
            &store,
            vec![create_add_action(&format!("{version}.parquet"))],
            version,
        )
        .await?;
    }
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let counting_engine =
        CountingEngine::new_only_storage_io(Arc::new(SyncEngine::new_with_store(store.clone())));
    assert!(
        snapshot
            .reader()
            .get_last_checkpoint_hint(&counting_engine)?
            .is_none()
    );
    assert_eq!(counting_engine.storage.op_count(), 0);
    let checkpoint_spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(
        NonZeroUsize::new(1),
    ));

    // WHEN: The writer publishes the checkpoint and returns a snapshot.
    let (_, checkpointed_snapshot) = snapshot.checkpoint(&engine, &checkpoint_spec)?;

    // THEN: Reading the published hint takes one storage operation and no Parquet reads.
    let last_checkpoint_hint = checkpointed_snapshot
        .reader()
        .get_last_checkpoint_hint(&counting_engine)?
        .unwrap();
    assert_eq!(counting_engine.storage.op_count(), 1);
    assert_eq!(last_checkpoint_hint.version(), num_add_commits);
    assert_eq!(last_checkpoint_hint.num_add_files(), Some(num_add_commits));
    assert_eq!(last_checkpoint_hint.estimated_num_sidecars(), None);
    assert_eq!(last_checkpoint_hint.num_remove_files(), None);
    assert_eq!(
        last_checkpoint_hint.oldest_sidecar_modification_time(),
        None
    );
    assert_eq!(last_checkpoint_hint.sidecar_size_in_bytes(), None);
    let hint_json = read_last_checkpoint_file(&store).await?;
    assert!(hint_json.get("v2Checkpoint").is_none());
    assert_eq!(hint_json["size"], 3 + 2 * num_add_commits);
    assert_eq!(hint_json["numOfAddFiles"], num_add_commits);
    let root = &checkpointed_snapshot.log_segment().listed.checkpoint_parts[0];
    assert_eq!(
        root.file_type,
        crate::path::LogPathFileType::ClassicCheckpoint
    );
    assert!(hint_json["sizeInBytes"].as_u64().unwrap() > root.location.size);

    let reloaded_snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    assert_eq!(
        reloaded_snapshot
            .reader()
            .get_last_checkpoint_hint(&counting_engine)?
            .as_ref(),
        Some(&last_checkpoint_hint)
    );
    assert_eq!(counting_engine.storage.op_count(), 2);
    assert_eq!(
        reloaded_snapshot.log_segment().checkpoint_hint(),
        Some(&last_checkpoint_hint)
    );
    #[cfg(feature = "declarative-plans")]
    {
        let info = reloaded_snapshot
            .reader()
            .get_checkpoint_info(&engine)?
            .unwrap();
        assert_eq!(info.last_checkpoint().size(), last_checkpoint_hint.size());
        assert_eq!(info.leaf_file_count(), num_add_commits as usize);
        assert_eq!(hint_json["sizeInBytes"], info.size_in_bytes());
    }
    assert!(
        reloaded_snapshot
            .log_segment()
            .checkpoint_hint_sidecars()
            .is_none()
    );
    assert!(
        reloaded_snapshot
            .log_segment()
            .checkpoint_hint_sidecar_file_schema()
            .is_none()
    );

    // WHEN: A commit advances the table without changing the selected checkpoint.
    let next_version = num_add_commits + 1;
    write_commit_to_store(
        &store,
        vec![create_add_action("tail.parquet")],
        next_version,
    )
    .await?;
    let snapshot_after_commit =
        Snapshot::builder_from(checkpointed_snapshot.clone()).build(&engine)?;
    assert_eq!(snapshot_after_commit.version(), next_version);
    assert_eq!(
        snapshot_after_commit
            .reader()
            .get_last_checkpoint_hint(&engine)?,
        Some(last_checkpoint_hint)
    );

    // THEN: The same hint remains available until the next checkpoint replaces it.
    let (_, next_checkpointed_snapshot) =
        snapshot_after_commit.checkpoint(&engine, &checkpoint_spec)?;
    let next_checkpoint_hint = next_checkpointed_snapshot
        .reader()
        .get_last_checkpoint_hint(&engine)?
        .unwrap();
    assert_eq!(next_checkpoint_hint.version(), next_version);
    assert_eq!(
        next_checkpoint_hint.num_add_files(),
        Some(num_add_commits + 1)
    );
    let snapshot_from_listing = Snapshot::builder_from(checkpointed_snapshot).build(&engine)?;
    assert_eq!(
        snapshot_from_listing.log_segment().checkpoint_version,
        Some(next_version)
    );
    assert_eq!(
        snapshot_from_listing
            .reader()
            .get_last_checkpoint_hint(&engine)?,
        Some(next_checkpoint_hint)
    );
    assert!(
        snapshot_after_commit
            .reader()
            .get_last_checkpoint_hint(&engine)?
            .is_none()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_or_invalid_hint_after_snapshot_load() -> Result<()> {
    // GIVEN: A snapshot with a matching hint on disk.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_commit_to_store(
        &store,
        vec![
            create_basic_protocol_action(),
            create_metadata_action(),
            create_add_action("A"),
        ],
        0, /* version */
    )
    .await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    snapshot.checkpoint(&engine, &CheckpointSpec::V1)?;
    let loaded = Snapshot::builder_for("memory:///").build(&engine)?;
    let reader = loaded.reader();
    assert!(reader.get_last_checkpoint_hint(&engine)?.is_some());

    // WHEN: The hint disappears or the latest contents cannot be parsed.
    let hint_path = Path::from("_delta_log/_last_checkpoint");
    store.delete(&hint_path).await.unwrap();
    assert!(reader.get_last_checkpoint_hint(&engine)?.is_none());
    store.put(&hint_path, "{".into()).await.unwrap();

    // THEN: Repeating the lookup never returns the previously loaded statistics.
    assert!(reader.get_last_checkpoint_hint(&engine)?.is_none());
    Ok(())
}

#[rstest::rstest]
#[case::v1(false)]
#[case::inline_v2(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_checkpoint_hint_keeps_only_published_totals(
    #[case] use_v2: bool,
) -> crate::Result<()> {
    // GIVEN: A table with a single checkpoint candidate.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let protocol = if use_v2 {
        create_v2_checkpoint_protocol_action()
    } else {
        Action::Protocol(Protocol::try_new_legacy(
            1, /* min_reader_version */
            2, /* min_writer_version */
        )?)
    };
    let metadata = if use_v2 {
        create_v2_checkpoint_metadata_action()
    } else {
        create_metadata_action()
    };
    write_commit_to_store(
        &store,
        vec![protocol, metadata, create_add_action("A")],
        0, /* version */
    )
    .await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let checkpoint_spec = CheckpointSpec::default();

    // WHEN: The writer publishes the checkpoint and returns a snapshot.
    let (_, checkpointed_snapshot) = snapshot.checkpoint(&engine, &checkpoint_spec)?;

    // THEN: The inline hint has totals but no sidecar or Remove statistics.
    let last_checkpoint_hint = checkpointed_snapshot
        .reader()
        .get_last_checkpoint_hint(&engine)?
        .unwrap();
    assert_eq!(last_checkpoint_hint.num_add_files(), Some(1));
    assert_eq!(last_checkpoint_hint.estimated_num_sidecars(), None);
    assert_eq!(last_checkpoint_hint.num_remove_files(), None);
    assert_eq!(last_checkpoint_hint.sidecar_size_in_bytes(), None);
    let reloaded_snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    assert_eq!(
        reloaded_snapshot
            .reader()
            .get_last_checkpoint_hint(&engine)?,
        Some(last_checkpoint_hint)
    );
    Ok(())
}

#[rstest::rstest]
#[case::no_feature(true, Some("v2"), false, SelectedCheckpointType::V1)]
#[case::unset(true, None, true, SelectedCheckpointType::V1)]
#[case::classic(true, Some("classic"), true, SelectedCheckpointType::V1)]
#[case::v2_inline(false, Some("v2"), true, SelectedCheckpointType::V2)]
#[case::v2_sidecars(true, Some("v2"), true, SelectedCheckpointType::V2)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_policy_selects_the_stored_format(
    #[case] request_sidecars: bool,
    #[case] policy: Option<&str>,
    #[case] supports_v2: bool,
    #[case] expected: SelectedCheckpointType,
) -> Result<()> {
    // GIVEN: Protocol support and the configured policy can differ.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let protocol = if supports_v2 {
        create_v2_checkpoint_protocol_action()
    } else {
        Action::Protocol(Protocol::try_new_legacy(
            1, /* min_reader_version */
            2, /* min_writer_version */
        )?)
    };
    let mut configuration = HashMap::new();
    if let Some(policy) = policy {
        configuration.insert("delta.checkpointPolicy".into(), policy.into());
    }
    write_commit_to_store(
        &store,
        vec![
            protocol,
            create_metadata_action_with_config(configuration),
            create_add_action("a.parquet"),
        ],
        0, /* version */
    )
    .await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;

    // WHEN: The caller delegates format selection to the table.
    let spec = if request_sidecars {
        CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(None))
    } else {
        CheckpointSpec::default()
    };
    let (_, checkpointed) = snapshot.checkpoint(&engine, &spec)?;

    // THEN: The returned type and stored action count agree on the layout. Every root has
    // protocol and metadata. V2 adds checkpointMetadata and sidecar output adds a reference.
    assert_eq!(checkpointed.known_checkpoint_type(), Some(expected));
    let expected_actions = match expected {
        SelectedCheckpointType::V1 => 3,
        SelectedCheckpointType::V2 if request_sidecars => 5,
        SelectedCheckpointType::V2 => 4,
    };
    assert_eq!(
        read_last_checkpoint_file(&store).await?["size"],
        expected_actions
    );
    Ok(())
}

#[tokio::test]
async fn test_no_checkpoint_on_unpublished_snapshot() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    // normal commit with catalog-managed protocol
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action_with_config(HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            )])),
            create_catalog_managed_protocol_action(),
        ],
        0,
    )
    .await?;

    // staged commit
    let staged_commit_path = Path::from(
        "_delta_log/_staged_commits/00000000000000000001.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
    );
    let add_action = Action::Add(Add::default());
    store
        .put(
            &staged_commit_path,
            serde_json::to_string(&add_action).unwrap().into(),
        )
        .await
        .unwrap();

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let staged_commit = FileMeta {
        location: Url::parse(
            "memory:///_delta_log/_staged_commits/00000000000000000001.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json",
        ).map_err(KernelError::from)?,
        last_modified: 0,
        size: 100,
    };
    let snapshot = Snapshot::builder_for(table_root.clone())
        .with_log_tail(vec![LogPath::try_new(staged_commit).unwrap()])
        .with_max_catalog_version(1)
        .build(&engine)?;

    assert!(matches!(
        snapshot.create_checkpoint_writer(&engine).unwrap_err(),
        Error::Kernel(KernelError::UnpublishedVersion(1))
    ));
    Ok(())
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[rstest::rstest]
#[tokio::test]
async fn test_no_standalone_checkpoint_on_adaptive_metadata_table(
    #[values(
        CheckpointSpec::V1,
        CheckpointSpec::default(),
        CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions::with_sidecars(None))
    )]
    spec: CheckpointSpec,
) -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let config = adaptive_metadata_table_configuration(test_schema_flat_with_column_mapping(), &[]);
    let commit = [
        json!({ "commitInfo": { "timestamp": 1, "inCommitTimestamp": 1 } }),
        json!({ "protocol": config.protocol() }),
        json!({ "metaData": config.metadata() }),
    ]
    .map(|action| action.to_string())
    .join("\n");
    add_commit("memory:///", store.as_ref(), 0, commit)
        .await
        .unwrap();

    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let message =
        "Standalone checkpoints are not yet supported for tables with adaptiveMetadata enabled";
    assert_result_error_with_message(snapshot.checkpoint(&engine, &spec), message);
    assert_result_error_with_message(snapshot.create_checkpoint_writer(&engine), message);
    Ok(())
}

/// Create an Add action with JSON stats
fn create_add_action_with_stats(path: &str, num_records: i64) -> Action {
    let stats = format!(
        r#"{{"numRecords":{num_records},"minValues":{{"id":1,"name":"alice"}},"maxValues":{{"id":100,"name":"zoe"}},"nullCount":{{"id":0,"name":5}}}}"#
    );
    Action::Add(Add {
        path: path.into(),
        data_change: true,
        stats: Some(stats),
        ..Default::default()
    })
}

#[rstest::rstest]
#[case::imperative(false)]
#[cfg_attr(feature = "declarative-plans", case::declarative(true))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_snapshot_checkpoint(#[case] declarative: bool) -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = checkpoint_engine(SyncEngine::new_with_store(store.clone()), declarative);
    // Version 0: metadata & protocol
    write_commit_to_store(
        &store,
        vec![create_metadata_action(), create_basic_protocol_action()],
        0,
    )
    .await?;

    // Version 1: add 3 files
    write_commit_to_store(
        &store,
        vec![
            create_add_action("file1.parquet"),
            create_add_action("file2.parquet"),
            create_add_action("file3.parquet"),
        ],
        1,
    )
    .await?;

    // Version 2: add 2 more files, remove 1
    write_commit_to_store(
        &store,
        vec![
            create_add_action("file4.parquet"),
            create_add_action("file5.parquet"),
            create_remove_action("file1.parquet"),
        ],
        2,
    )
    .await?;

    // Version 3: add 1 file, remove 2
    write_commit_to_store(
        &store,
        vec![
            create_add_action("file6.parquet"),
            create_remove_action("file2.parquet"),
            create_remove_action("file3.parquet"),
        ],
        3,
    )
    .await?;

    // Version 4: add 2 files
    write_commit_to_store(
        &store,
        vec![
            create_add_action("file7.parquet"),
            create_add_action("file8.parquet"),
        ],
        4,
    )
    .await?;

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let snapshot = Snapshot::builder_for(table_root.clone()).build(&engine)?;

    write_v1_checkpoint(&snapshot, &engine, declarative)?;

    // First checkpoint: 1 metadata + 1 protocol + 5 add + 3 remove = 10, numOfAddFiles = 5
    let checkpoint_path = Path::from("_delta_log/00000000000000000004.checkpoint.parquet");
    let checkpoint_size = store
        .head(&checkpoint_path)
        .await
        .map_err(KernelError::from)?
        .size;
    assert_last_checkpoint_contents(&store, 4, 10, 5, checkpoint_size).await?;

    // Version 5: add 2 files, remove 1
    write_commit_to_store(
        &store,
        vec![
            create_add_action("file9.parquet"),
            create_add_action("file10.parquet"),
            create_remove_action("file4.parquet"),
        ],
        5,
    )
    .await?;

    // Version 6: add 1 file
    write_commit_to_store(&store, vec![create_add_action("file11.parquet")], 6).await?;

    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;

    write_v1_checkpoint(&snapshot, &engine, declarative)?;

    // Second checkpoint: 1 metadata + 1 protocol + 7 add + 4 remove = 13, numOfAddFiles = 7
    let checkpoint_path = Path::from("_delta_log/00000000000000000006.checkpoint.parquet");
    let checkpoint_size = store
        .head(&checkpoint_path)
        .await
        .map_err(KernelError::from)?
        .size;
    assert_last_checkpoint_contents(&store, 6, 13, 7, checkpoint_size).await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_checkpoint_preserves_domain_metadata() -> Result<()> {
    // ===== Setup =====
    let tmp_dir = tempdir().unwrap();
    let table_path = tmp_dir.path();
    let table_url = Url::from_directory_path(table_path).unwrap();
    std::fs::create_dir_all(table_path.join("_delta_log")).unwrap();

    // ===== Create Table =====
    let commit0 = [
        json!({
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": [],
                "writerFeatures": ["domainMetadata"]
            }
        }),
        json!({
            "metaData": {
                "id": "test-table-id",
                "format": { "provider": "parquet", "options": {} },
                "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"value\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}",
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 1587968585495i64
            }
        }),
    ]
    .map(|j| j.to_string())
    .join("\n");
    std::fs::write(
        table_path.join("_delta_log/00000000000000000000.json"),
        commit0,
    )
    .unwrap();

    // ===== Create Engine =====
    let engine = SyncEngine::new();

    let commit_domain_metadata = |domain: &str, value: &str| -> Result<()> {
        let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
        let txn = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_domain_metadata(domain, value)
            .build(&engine)?;
        let result = txn.commit(&engine, &FileSystemCommitter)?;
        assert!(result.is_committed());
        Ok(())
    };

    // ===== Commit Domain Metadata =====
    commit_domain_metadata("foo", "bar1")?;
    commit_domain_metadata("foo", "bar2")?;

    // ===== Case 1: Verify domain metadata is preserved *before* checkpoint =====
    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    assert_eq!(snapshot.version(), 2);
    let domain_value = snapshot.reader().get_domain_metadata("foo", &engine)?;
    assert_eq!(domain_value, Some("bar2".to_string()));

    // Trigger checkpoint
    snapshot.checkpoint(&engine, &CheckpointSpec::default())?;

    // ===== Case 2: Verify domain metadata is preserved *after* checkpoint =====
    let snapshot = Snapshot::builder_for(table_url)
        .at_version(2)
        .build(&engine)?;
    let domain_value = snapshot.reader().get_domain_metadata("foo", &engine)?;
    assert_eq!(domain_value, Some("bar2".to_string()));

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_checkpoint_excludes_tombstoned_domain_metadata() -> Result<()> {
    // ===== Setup =====
    let tmp_dir = tempdir().unwrap();
    let table_path = tmp_dir.path();
    let table_url = Url::from_directory_path(table_path).unwrap();
    std::fs::create_dir_all(table_path.join("_delta_log")).unwrap();

    // ===== Create Table with domainMetadata feature =====
    let commit0 = [
        json!({
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": [],
                "writerFeatures": ["domainMetadata"]
            }
        }),
        json!({
            "metaData": {
                "id": "test-table-id",
                "format": { "provider": "parquet", "options": {} },
                "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"value\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}",
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 1587968585495i64
            }
        }),
    ]
    .map(|j| j.to_string())
    .join("\n");
    std::fs::write(
        table_path.join("_delta_log/00000000000000000000.json"),
        commit0,
    )
    .unwrap();

    // ===== Create Engine =====
    // Use SyncEngine::new() (not new_with_store(LocalFileSystem::new())) so the engine builds
    // per-URL LocalFileSystem instances rooted at the URL's drive. The bare
    // LocalFileSystem::new() rejects absolute Windows paths via file:// URLs.
    let engine = SyncEngine::new();

    // ===== Commit domain metadata for "foo" =====
    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_domain_metadata("foo", "bar")
        .build(&engine)?;
    let result = txn.commit(&engine, &FileSystemCommitter)?;
    assert!(result.is_committed());

    // Verify domain exists before removal
    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    assert_eq!(
        snapshot.reader().get_domain_metadata("foo", &engine)?,
        Some("bar".to_string())
    );

    // ===== Remove domain metadata for "foo" (tombstone) =====
    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let result = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_domain_metadata_removed("foo")
        .build(&engine)?
        .commit(&engine, &FileSystemCommitter)?;
    assert!(result.is_committed());

    // Verify domain is gone before checkpoint
    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    assert_eq!(snapshot.reader().get_domain_metadata("foo", &engine)?, None);

    // ===== Write checkpoint =====
    snapshot.checkpoint(&engine, &CheckpointSpec::default())?;

    // ===== Verify tombstoned domain is NOT present after loading from checkpoint =====
    let snapshot = Snapshot::builder_for(table_url)
        .at_version(snapshot.version())
        .build(&engine)?;
    assert_eq!(snapshot.reader().get_domain_metadata("foo", &engine)?, None);

    Ok(())
}

#[rstest::rstest]
#[case::imperative(false)]
#[cfg_attr(feature = "declarative-plans", case::declarative(true))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_checkpoint_skips_last_checkpoint_write_when_hint_version_is_newer(
    #[case] declarative: bool,
) -> Result<()> {
    // GIVEN: a table with a checkpoint and hint at version 2.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    let _ = create_table(
        table_root.as_str(),
        schema_ref! { nullable "value": INTEGER },
        "test",
        true,
    )
    .build(&engine)?
    .commit(&engine, &FileSystemCommitter)?;

    // Version 1
    add_commit(
        table_root.as_str(),
        store.as_ref(),
        1,
        actions_to_string(vec![TestAction::Add("file1.parquet".to_string())]),
    )
    .await
    .map_err(|err| crate::KernelError::generic(err.to_string()))?;

    // Version 2
    add_commit(
        table_root.as_str(),
        store.as_ref(),
        2,
        actions_to_string(vec![TestAction::Add("file2.parquet".to_string())]),
    )
    .await
    .map_err(|err| crate::KernelError::generic(err.to_string()))?;

    // Checkpoint at version 2
    let snapshot_v2 = Snapshot::builder_for(table_root.clone()).build(&engine)?;
    assert_eq!(snapshot_v2.version(), 2);
    write_v1_checkpoint(&snapshot_v2, &engine, declarative)?;
    let last_checkpoint = read_last_checkpoint_file(&store).await?;
    let size_in_bytes = last_checkpoint
        .get("sizeInBytes")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            crate::KernelError::generic("missing or invalid sizeInBytes in _last_checkpoint")
        })?;
    assert_last_checkpoint_contents(&store, 2, 4, 2, size_in_bytes).await?;

    // WHEN: an older snapshot that knows about the newer hint writes a checkpoint.
    let snapshot_v1 = Snapshot::builder_for(table_root)
        .at_version(1)
        .build(&engine)?;
    assert_eq!(snapshot_v1.log_segment().last_checkpoint_version(), Some(2));
    let hint_path = Path::from("_delta_log/_last_checkpoint");
    let previous_hint = store.get(&hint_path).await.unwrap().bytes().await.unwrap();
    assert!(
        snapshot_v1
            .reader()
            .get_last_checkpoint_hint(&engine)?
            .is_none()
    );
    if declarative {
        write_v1_checkpoint(&snapshot_v1, &engine, declarative)?;
    } else {
        let (_, historical_snapshot) =
            snapshot_v1.checkpoint(&engine, &CheckpointSpec::default())?;
        assert_eq!(
            historical_snapshot.log_segment().last_checkpoint_version(),
            Some(2)
        );
        assert!(
            historical_snapshot
                .reader()
                .get_last_checkpoint_hint(&engine)?
                .is_none()
        );
    }

    // THEN: the checkpoint exists and every byte of the newer hint is unchanged.
    assert_eq!(
        store.get(&hint_path).await.unwrap().bytes().await.unwrap(),
        previous_hint,
    );
    store
        .head(&Path::from(
            "_delta_log/00000000000000000001.checkpoint.parquet",
        ))
        .await
        .unwrap();
    Ok(())
}

/// Helper to create metadata action with specific stats settings
fn create_metadata_with_stats_config(
    write_stats_as_json: bool,
    write_stats_as_struct: bool,
) -> Action {
    create_metadata_with_stats_config_and_partitions(
        write_stats_as_json,
        write_stats_as_struct,
        vec![],
    )
}

/// Helper to create metadata action with stats settings and partition columns
pub(super) fn create_metadata_with_stats_config_and_partitions(
    write_stats_as_json: bool,
    write_stats_as_struct: bool,
    partition_columns: Vec<String>,
) -> Action {
    let config = HashMap::from([
        (
            "delta.checkpoint.writeStatsAsJson".to_string(),
            write_stats_as_json.to_string(),
        ),
        (
            "delta.checkpoint.writeStatsAsStruct".to_string(),
            write_stats_as_struct.to_string(),
        ),
    ]);
    Action::Metadata(
        Metadata::try_new(
            Some("test-table".into()),
            None,
            schema_ref! {
                nullable "id": LONG,
                nullable "name": STRING,
                nullable "category": STRING,
            },
            partition_columns,
            0,
            config,
        )
        .unwrap(),
    )
}

/// Verifies checkpoint schema has expected fields based on stats configuration.
/// Non-partitioned tables should never have `partitionValues_parsed`.
fn verify_checkpoint_schema(
    schema: &Schema,
    expect_stats: bool,
    expect_stats_parsed: bool,
) -> KernelResult<()> {
    verify_checkpoint_schema_with_partitions(schema, expect_stats, expect_stats_parsed, false)
}

/// Verifies checkpoint schema has expected fields based on stats and partition configuration.
fn verify_checkpoint_schema_with_partitions(
    schema: &Schema,
    expect_stats: bool,
    expect_stats_parsed: bool,
    expect_partition_values_parsed: bool,
) -> KernelResult<()> {
    let add_field = schema
        .field_with_name("add")
        .expect("schema should have 'add' field");

    if let DataType::Struct(add_fields) = add_field.data_type() {
        let has_stats = add_fields.iter().any(|f| f.name() == "stats");
        let has_stats_parsed = add_fields.iter().any(|f| f.name() == "stats_parsed");
        let has_pv_parsed = add_fields
            .iter()
            .any(|f| f.name() == "partitionValues_parsed");

        assert_eq!(
            has_stats, expect_stats,
            "stats field: expected={expect_stats}, actual={has_stats}"
        );
        assert_eq!(
            has_stats_parsed, expect_stats_parsed,
            "stats_parsed field: expected={expect_stats_parsed}, actual={has_stats_parsed}"
        );
        assert_eq!(
            has_pv_parsed, expect_partition_values_parsed,
            "partitionValues_parsed field: expected={expect_partition_values_parsed}, actual={has_pv_parsed}"
        );
    } else {
        panic!("add field should be a struct");
    }
    Ok(())
}

#[rstest::rstest]
#[case::imperative_json(false, false)]
#[case::imperative_structured(true, false)]
#[cfg_attr(feature = "declarative-plans", case::declarative_json(false, true))]
#[cfg_attr(
    feature = "declarative-plans",
    case::declarative_structured(true, true)
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_stats_config_round_trip(
    #[values(true, false)] json1: bool,
    #[values(true, false)] struct1: bool,
    #[values(true, false)] json2: bool,
    #[case] struct2: bool,
    #[case] declarative: bool,
) -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;

    // Commit 0: protocol + metadata with initial settings
    write_commit_to_store(
        &store,
        vec![
            create_basic_protocol_action(),
            create_metadata_with_stats_config(json1, struct1),
        ],
        0,
    )
    .await?;

    // Commit 1: add action with JSON stats
    write_commit_to_store(
        &store,
        vec![create_add_action_with_stats("file1.parquet", 100)],
        1,
    )
    .await?;

    // Write checkpoint 1 to parquet with (json1, struct1) settings
    let snapshot1 = Snapshot::builder_for(table_root.clone()).build(&engine)?;
    snapshot1.checkpoint(&engine, &CheckpointSpec::default())?;

    // Commit 2: update metadata with new settings
    write_commit_to_store(
        &store,
        vec![create_metadata_with_stats_config(json2, struct2)],
        2,
    )
    .await?;

    let snapshot2 = Snapshot::builder_for(table_root).build(&engine)?;
    let writer2 = snapshot2.create_checkpoint_writer(&engine)?;
    let batches = checkpoint_batches(&writer2, &engine, declarative)?;
    verify_checkpoint_schema(&batches[0].schema(), json2, struct2)?;

    Ok(())
}

/// Same as `test_stats_config_round_trip` but with a partitioned table.
/// Verifies that `partitionValues_parsed` is included in the checkpoint schema when
/// `writeStatsAsStruct` is true, and omitted when false.
#[rstest::rstest]
#[case::imperative_json(false, false)]
#[case::imperative_structured(true, false)]
#[cfg_attr(feature = "declarative-plans", case::declarative_json(false, true))]
#[cfg_attr(
    feature = "declarative-plans",
    case::declarative_structured(true, true)
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_stats_config_round_trip_partitioned(
    #[values(true, false)] json1: bool,
    #[values(true, false)] struct1: bool,
    #[values(true, false)] json2: bool,
    #[case] struct2: bool,
    #[case] declarative: bool,
) -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;

    // Commit 0: protocol + partitioned metadata with initial settings
    write_commit_to_store(
        &store,
        vec![
            create_basic_protocol_action(),
            create_metadata_with_stats_config_and_partitions(
                json1,
                struct1,
                vec!["category".into()],
            ),
        ],
        0,
    )
    .await?;

    // Commit 1: add action with partition values and JSON stats
    let mut add = Add {
        path: "category=books/file1.parquet".into(),
        data_change: true,
        stats: Some(
            r#"{"numRecords":100,"minValues":{"id":1,"name":"alice"},"maxValues":{"id":100,"name":"zoe"},"nullCount":{"id":0,"name":5}}"#.into(),
        ),
        ..Default::default()
    };
    add.partition_values
        .insert("category".into(), "books".into());
    write_commit_to_store(&store, vec![Action::Add(add)], 1).await?;

    // Write checkpoint 1 with (json1, struct1) settings
    let snapshot1 = Snapshot::builder_for(table_root.clone()).build(&engine)?;
    snapshot1.checkpoint(&engine, &CheckpointSpec::default())?;

    // Commit 2: update metadata with new settings
    write_commit_to_store(
        &store,
        vec![create_metadata_with_stats_config_and_partitions(
            json2,
            struct2,
            vec!["category".into()],
        )],
        2,
    )
    .await?;

    // Build snapshot that reads from checkpoint 1 + commit 2
    let snapshot2 = Snapshot::builder_for(table_root).build(&engine)?;
    let writer2 = snapshot2.create_checkpoint_writer(&engine)?;
    let all_batches = checkpoint_batches(&writer2, &engine, declarative)?;

    // Verify checkpoint schema matches new settings
    verify_checkpoint_schema_with_partitions(
        &all_batches[0].schema(),
        json2,
        struct2,
        struct2, // partitionValues_parsed present iff writeStatsAsStruct=true
    )?;

    // When writeStatsAsStruct=true, verify partitionValues_parsed contains correct values
    if struct2 {
        let mut found_add = false;
        for record_batch in &all_batches {
            let add_col = test_utils::get_column!(record_batch, "add", StructArray);
            for row in 0..record_batch.num_rows() {
                if !add_col.is_valid(row) {
                    continue;
                }
                found_add = true;
                let pv_parsed =
                    test_utils::get_column!(add_col, "partitionValues_parsed", StructArray);
                let category_col = pv_parsed
                    .column_by_name("category")
                    .expect("partitionValues_parsed should have category field");
                assert_eq!(category_col.as_string::<i32>().value(row), "books");
            }
        }
        assert!(found_add, "should have found an add action");
    }

    Ok(())
}

// This tests that we can change the metadata of a schema field in between checkpoints and still
// manage to checkpoint, with parsed stats enabled.
// The checkpoint at version 0 is written with a schema without field metadata, so its
// stats_parsed nullCount fields are plain Int64. Then a new metadata action at version 1
// adds `__CHAR_VARCHAR_TYPE_STRING` to the "name" field. When checkpointing version 1,
// the kernel builds a stats schema with that metadata on nullCount fields (via
// NullCountStatsTransform), but the stats_parsed data from the old checkpoint lacks it,
// causing an Arrow schema mismatch in the COALESCE expression.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_checkpoint_with_varchar_metadata_on_field() -> Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());

    let config = HashMap::from([
        ("delta.checkpoint.writeStatsAsJson".into(), "true".into()),
        ("delta.checkpoint.writeStatsAsStruct".into(), "true".into()),
    ]);

    // Version 0: schema WITHOUT __CHAR_VARCHAR_TYPE_STRING + add with stats
    let schema_v0 = schema_ref! {
        nullable "id": LONG,
        nullable "name": STRING,
    };
    write_commit_to_store(
        &store,
        vec![
            create_basic_protocol_action(),
            Action::Metadata(
                Metadata::try_new(
                    Some("test".into()),
                    None,
                    schema_v0,
                    vec![],
                    0,
                    config.clone(),
                )
                .unwrap(),
            ),
            Action::Add(Add {
                path: "file1.parquet".into(),
                data_change: true,
                stats: Some(
                    r#"{"numRecords":10,"minValues":{"id":1,"name":"alice"},"maxValues":{"id":100,"name":"zoe"},"nullCount":{"id":0,"name":2}}"#.into(),
                ),
                ..Default::default()
            }),
        ],
        0,
    )
    .await?;

    // Checkpoint version 0: stats_parsed nullCount fields are plain Int64 (no metadata)
    let table_root = Url::parse("memory:///").map_err(KernelError::from)?;
    Snapshot::builder_for(table_root.clone())
        .build(&engine)?
        .checkpoint(&engine, &CheckpointSpec::default())?;

    // Version 1: new metadata WITH __CHAR_VARCHAR_TYPE_STRING on the "name" field
    let schema_v1 = schema_ref! {
        nullable "id": LONG,
        (StructField::nullable("name", KernelDataType::STRING).with_metadata([(
                "__CHAR_VARCHAR_TYPE_STRING",
                crate::schema::MetadataValue::String("varchar(255)".to_string()),
            )])),
    };
    write_commit_to_store(
        &store,
        vec![Action::Metadata(
            Metadata::try_new(Some("test".into()), None, schema_v1, vec![], 0, config).unwrap(),
        )],
        1,
    )
    .await?;

    // Checkpoint version 1: the add from checkpoint 0 has stats_parsed with nullCount fields
    // lacking metadata. Ensure our checkpointing drops the new metadata for the stats fields and
    // doesn't see a mismatch
    Snapshot::builder_for(table_root)
        .build(&engine)?
        .checkpoint(&engine, &CheckpointSpec::default())?;

    Ok(())
}
