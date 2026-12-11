use std::sync::Arc;

use ::test_utils::table_builder::{FeatureSet, LogState, TableConfig, TestTable, TestTableBuilder};
use bytes::Bytes;
use rstest::rstest;
use url::Url;

use super::CHECKPOINT_SCHEMA_THRESHOLD;
use crate::checkpoint::{CheckpointSpec, SelectedCheckpointType};
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::sync::SyncEngine;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::path::ParsedLogPath;
use crate::schema::DataType;
use crate::snapshot::CheckpointWriteResult;
use crate::transaction::UpdateTableOperation;
use crate::unit_test_utils::copy_test_table;
use crate::unit_test_utils::plans::{execute_plan as execute, json_rows};
use crate::{Engine, Error, KernelError, KernelResult, Snapshot, SnapshotRef};

pub(super) fn checkpoint_table(
    state: &str,
    structured_stats: Option<bool>,
) -> Result<(TestTable, SnapshotRef, SyncEngine), Box<dyn std::error::Error>> {
    let empty = matches!(state, "empty" | "oversized_schema");
    let log_state = if empty {
        LogState::with_latest_version(0)
    } else {
        LogState::with_latest_version(2)
            .maybe_with_checkpoint_at((state == "predecessor").then_some(1))
    };
    let builder = TestTableBuilder::new()
        .with_features(FeatureSet::new().domain_metadata().deletion_vectors())
        .with_log_state(log_state)
        .with_data(1, 1);
    let builder = if state == "oversized_schema" {
        let name = "x".repeat(CHECKPOINT_SCHEMA_THRESHOLD);
        let schema = ::test_utils::table_builder::partitioned_schema();
        let field = schema.field("part_long").unwrap().with_name(name.clone());
        builder
            .with_schema(schema.add([field])?.project(&["value", name.as_str()])?)
            .with_partition_columns([name])
    } else if state == "partitioned" {
        builder.with_partition_columns(["long_col"])
    } else {
        builder
    };
    let builder = if let Some(enabled) = structured_stats {
        builder.with_table_config(TableConfig::new().write_stats_as_struct(enabled))
    } else {
        builder
    };
    let table = builder.build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let mut snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    if !empty {
        let first = Snapshot::builder_for(table.table_root())
            .at_version(1)
            .build(&engine)?;
        let scan = first.scan_builder().build()?;
        let mut transaction = snapshot
            .update_table(UpdateTableOperation::Delete, "checkpoint-plan-test", true)
            .with_transaction_id("app", 1)
            .with_domain_metadata("test", r#"{"version":1}"#)
            .build(&engine)?;
        for metadata in scan.scan_metadata(&engine)? {
            transaction.remove_files(metadata?.scan_files);
        }
        snapshot = transaction
            .commit(&engine, &FileSystemCommitter)?
            .unwrap_post_commit_snapshot();
    }
    Ok((table, snapshot, engine))
}

pub(super) fn file_bytes(engine: &dyn Engine, path: &Url) -> KernelResult<Bytes> {
    engine
        .storage_handler()
        .read_files(vec![(path.clone(), None)])?
        .next()
        .expect("expected one file read")
}

#[rstest]
#[case::default(None)]
#[case::explicit(Some(CheckpointSpec::V1))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_writes_v1_with_only_a_plan_executor(
    #[case] spec: Option<CheckpointSpec>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_, snapshot, engine) = checkpoint_table("mixed", None)?;
    let no_io = Arc::new(CountingEngine::new_no_io(Arc::new(SyncEngine::new())));
    let plan_only =
        DelegatingEngine::new(no_io).with_plan_executor(engine.require_plan_executor()?);
    let (result, updated) = snapshot.checkpoint(&plan_only, spec.as_ref())?;
    assert_eq!(result, CheckpointWriteResult::Written);
    assert_eq!(
        updated.reader().get_checkpoint_type(&plan_only)?,
        Some(SelectedCheckpointType::V1)
    );
    assert_eq!(
        snapshot.checkpoint(&plan_only, None)?.0,
        CheckpointWriteResult::AlreadyExists
    );
    Ok(())
}

#[rstest]
#[case::empty("empty")]
#[case::mixed("mixed")]
#[case::predecessor("predecessor")]
#[case::deletion_vector("deletion_vector")]
#[case::partitioned("partitioned")]
#[case::oversized_schema("oversized_schema")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_plan_writes_actions_and_reloads_without_hint(
    #[case] state: &str,
    #[values(None, Some(false), Some(true))] structured_stats: Option<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V1 table with default or explicit statistics settings and optional partitioning.
    let (table, mut snapshot, engine) = checkpoint_table(state, structured_stats)?;
    if state == "deletion_vector" {
        let action = super::tests::add("dv.parquet", Some(0));
        ::test_utils::add_commit(
            table.table_root(),
            table.store().as_ref(),
            snapshot.version() + 1,
            action.to_string(),
        )
        .await?;
        snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    }
    if state == "mixed" {
        snapshot = snapshot.write_checksum(&engine)?.1;
        assert!(snapshot.crc_at_version().is_some());
    }
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    let log = snapshot.log_segment().log_root.clone();
    let hint_path = log.join("_last_checkpoint")?;
    let storage = engine.storage_handler();
    let expected = json_rows(
        &execute(&engine, writer.checkpoint_rows_plan(&engine)?)?,
        false,
    )?;
    assert_eq!(
        expected.len(),
        match state {
            "empty" | "oversized_schema" => 2,
            "deletion_vector" => 7,
            _ => 6,
        }
    );
    let expected_adds = expected
        .iter()
        .filter(|row| row.get("add").is_some())
        .count();

    let original_segment = snapshot.log_segment().clone();
    let original_hint = snapshot.to_snapshot_hint()?;
    // WHEN: the explicit plan API writes the checkpoint and its hint together.
    let published = writer.write_declarative_checkpoint(&engine)?;
    // THEN: the returned snapshot preserves state and caches while the original stays unchanged.
    assert_eq!(
        snapshot.last_checkpoint_hint(),
        original_segment.last_checkpoint_metadata.as_ref()
    );
    assert!(!Arc::ptr_eq(&snapshot, &published));
    assert_eq!(published.version(), snapshot.version());
    assert_eq!(
        published.table_configuration(),
        snapshot.table_configuration()
    );
    assert_eq!(
        published.is_built_as_latest(),
        snapshot.is_built_as_latest()
    );
    assert_eq!(
        published.skipped_new_checkpoints(),
        snapshot.skipped_new_checkpoints()
    );
    assert_eq!(
        published.known_checkpoint_type(),
        snapshot.known_checkpoint_type()
    );
    if let Some(crc) = snapshot.base_crc() {
        assert!(Arc::ptr_eq(crc, published.base_crc().unwrap()));
    } else {
        assert!(published.base_crc().is_none());
    }
    assert_eq!(
        published.cached_checkpoint_info(),
        snapshot.cached_checkpoint_info()
    );
    if state == "predecessor" {
        let cached = snapshot.cached_checkpoint_info().unwrap().as_ref().unwrap();
        let counted =
            CountingEngine::new_no_io(Arc::new(SyncEngine::new_with_store(table.store().clone())));
        assert!(Arc::ptr_eq(
            cached,
            &published.checkpoint_info(&counted)?.unwrap()
        ));
        counted.assert_no_io();
    }
    let descriptor = storage.head(&writer.checkpoint_path()?)?;
    let stored = descriptor.clone();

    // THEN: persisted fields honor the writer's settings and preserve state after log cleanup.
    let disk_schema = engine
        .parquet_handler()
        .read_parquet_footer(&descriptor)?
        .schema;
    assert_eq!(
        disk_schema
            .field_at(&crate::expressions::column_name!("add.stats_parsed"))
            .is_ok(),
        structured_stats.unwrap_or(false),
    );
    assert_eq!(
        disk_schema
            .field_at(&crate::expressions::column_name!(
                "add.partitionValues_parsed"
            ))
            .is_ok(),
        matches!(state, "partitioned" | "oversized_schema") && structured_stats.unwrap_or(false),
    );
    let DataType::Struct(remove) = disk_schema.field("remove").unwrap().data_type() else {
        panic!("remove must be a struct");
    };
    assert!(remove.field("stats").is_none());
    assert!(remove.field("tags").is_none());
    let persisted = engine
        .parquet_handler()
        .read_parquet_files(&[descriptor], disk_schema.clone(), None)?
        .map(|data| data?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    let actual = json_rows(&persisted, false)?;
    assert_eq!(actual, expected);
    for row in &actual {
        if structured_stats == Some(true)
            && let Some(add) = row.get("add")
        {
            assert_eq!(
                add["stats_parsed"]["numRecords"].as_u64(),
                Some(if add["path"] == "dv.parquet" { 2 } else { 1 }),
            );
        }
        for name in ["add", "remove"] {
            if let Some(action) = row.get(name) {
                assert_eq!(action["dataChange"], false);
            }
        }
    }

    let bytes = file_bytes(&engine, &hint_path)?;
    let hint_json: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert!(!hint_json.as_object().unwrap().contains_key("checksum"));
    let oversized_schema = state == "oversized_schema" && structured_stats == Some(true);
    let hint: LastCheckpointHint = serde_json::from_slice(&bytes)?;
    assert_eq!(hint.version, snapshot.version());
    assert_eq!(hint.size, expected.len() as i64);
    assert_eq!(hint.num_of_add_files, Some(expected_adds as i64));
    assert_eq!(hint.size_in_bytes, Some(stored.size as i64));
    assert_eq!(
        hint.checkpoint_schema,
        (!oversized_schema).then_some(disk_schema)
    );
    assert!(hint.applies_to(&[ParsedLogPath::new(stored.clone()).unwrap()]));
    assert_eq!(published.last_checkpoint_hint(), Some(&hint));
    let mut published_segment = original_segment.clone();
    published_segment.last_checkpoint_metadata = Some(hint.clone());
    assert_eq!(published.log_segment(), &published_segment);
    let copied = Snapshot::builder_from(published.clone())
        .skip_new_checkpoints()
        .build(&engine)?;
    assert!(!Arc::ptr_eq(&published, &copied));
    assert_eq!(copied.last_checkpoint_hint(), Some(&hint));
    assert_eq!(snapshot.log_segment(), &original_segment);
    assert_eq!(
        snapshot.to_snapshot_hint()?.last_checkpoint_hint(),
        original_hint.last_checkpoint_hint(),
    );
    assert_eq!(
        published.to_snapshot_hint()?.last_checkpoint_hint(),
        original_hint.last_checkpoint_hint(),
    );
    let checkpoint_bytes = file_bytes(&engine, &stored.location)?;
    let error = writer.write_declarative_checkpoint(&engine).unwrap_err();
    assert!(matches!(error, Error::Kernel(error)
        if matches!(error.without_backtrace(), KernelError::FileAlreadyExists(_))));
    assert_eq!(file_bytes(&engine, &stored.location)?, checkpoint_bytes);
    assert_eq!(file_bytes(&engine, &hint_path)?, bytes);

    // Retain the target commit for timestamp lookup; older history cannot mask the checkpoint.
    for file in storage.list_from(&log, None)? {
        let file = file?;
        if ParsedLogPath::new(file.clone()).is_some_and(|path| path.version < snapshot.version()) {
            storage.delete(&file.location)?;
        }
    }
    // THEN: the checkpoint loads after cleanup both with and without its hint.
    let with_hint = Snapshot::builder_for(snapshot.table_root()).build(&engine)?;
    assert_eq!(with_hint.version(), snapshot.version());
    assert_eq!(
        with_hint.log_segment().checkpoint_version,
        Some(snapshot.version())
    );
    let known_writer = with_hint.create_checkpoint_writer(&engine)?;
    let counted = Arc::new(CountingEngine::new(Arc::new(SyncEngine::new_with_store(
        table.store().clone(),
    ))));
    let no_executor = DelegatingEngine::new(counted.clone()).without_plan_executor();
    // WHEN: the snapshot knows its checkpoint, executor availability still takes precedence.
    ::test_utils::assert_result_error_with_message(
        known_writer.write_declarative_checkpoint(&no_executor),
        "does not provide a PlanExecutor",
    );
    let error = known_writer
        .write_declarative_checkpoint(counted.as_ref())
        .unwrap_err();
    // THEN: the known checkpoint is rejected without planning I/O or executor operations.
    assert!(matches!(error, Error::Kernel(error)
        if matches!(error.without_backtrace(), KernelError::FileAlreadyExists(_))));
    counted.assert_no_io();

    storage.delete(&hint_path)?;
    let reloaded = Snapshot::builder_for(snapshot.table_root()).build(&engine)?;
    assert_eq!(reloaded.version(), snapshot.version());
    assert_eq!(
        reloaded.log_segment().checkpoint_version,
        Some(snapshot.version())
    );
    assert_eq!(
        reloaded.table_configuration().metadata(),
        snapshot.table_configuration().metadata()
    );
    assert_eq!(
        reloaded.table_configuration().protocol(),
        snapshot.table_configuration().protocol()
    );
    let reloaded_writer = reloaded.clone().create_checkpoint_writer(&engine)?;
    let reloaded_rows = json_rows(
        &execute(&engine, reloaded_writer.checkpoint_rows_plan(&engine)?)?,
        false,
    )?;
    assert_eq!(reloaded_rows, expected);
    if matches!(state, "mixed" | "predecessor" | "deletion_vector") {
        assert_eq!(
            reloaded.reader().get_app_id_version("app", &engine)?,
            Some(1)
        );
        assert_eq!(
            reloaded.reader().get_domain_metadata("test", &engine)?,
            Some(r#"{"version":1}"#.into())
        );
    }
    Ok(())
}

#[rstest]
#[case::without_checkpoint(false)]
#[case::with_checkpoint(true)]
fn checkpoint_rejects_v2_output_without_io(
    #[case] checkpoint_exists: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V2 writer and the files stored before checkpointing.
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .with_log_state(
            LogState::with_latest_version(0)
                .maybe_with_checkpoint_at(checkpoint_exists.then_some(0)),
        )
        .build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(
        snapshot.log_segment().checkpoint_version,
        checkpoint_exists.then_some(0)
    );
    let log = snapshot.log_segment().log_root.clone();
    let before = engine
        .storage_handler()
        .list_from(&log, None)?
        .collect::<KernelResult<Vec<_>>>()?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let no_io = Arc::new(CountingEngine::new_no_io(Arc::new(SyncEngine::new())));
    let no_executor = DelegatingEngine::new(no_io.clone()).without_plan_executor();
    // WHEN: data planning rejects V2 without I/O.
    ::test_utils::assert_result_error_with_message(
        writer.checkpoint_rows_plan(&no_executor),
        "This plan requires a V1 checkpoint writer",
    );
    // WHEN: execution needs an executor before format validation.
    ::test_utils::assert_result_error_with_message(
        writer.write_declarative_checkpoint(&no_executor),
        "does not provide a PlanExecutor",
    );
    // WHEN: an executor permits format validation without other handlers.
    let plan_only =
        DelegatingEngine::new(no_io).with_plan_executor(engine.require_plan_executor()?);
    ::test_utils::assert_result_error_with_message(
        writer.write_declarative_checkpoint(&plan_only),
        "This plan requires a V1 checkpoint writer",
    );
    // THEN: none of these failures creates or changes files.
    assert_eq!(
        engine
            .storage_handler()
            .list_from(&log, None)?
            .collect::<KernelResult<Vec<_>>>()?,
        before
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_snapshot_reuses_published_hint_and_can_publish_its_own()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a snapshot that has published its checkpoint after construction.
    let (table, snapshot, engine) = checkpoint_table("mixed", None)?;
    let original = snapshot.clone();
    let snapshot = snapshot
        .clone()
        .create_checkpoint_writer(&engine)?
        .write_declarative_checkpoint(&engine)?;
    assert!(original.last_checkpoint_hint().is_none());
    let published = snapshot.last_checkpoint_hint().unwrap().clone();
    ::test_utils::add_commit(
        table.table_root(),
        table.store().as_ref(),
        snapshot.version() + 1,
        r#"{"commitInfo":{}}"#.to_string(),
    )
    .await?;

    // WHEN: an incremental snapshot deliberately skips the published checkpoint.
    let ignored = Snapshot::builder_from(snapshot.clone())
        .skip_new_checkpoints()
        .build(&engine)?;
    // THEN: the getter retains the hint without claiming it describes the replay segment.
    assert_eq!(ignored.last_checkpoint_hint(), Some(&published));
    assert!(ignored.log_segment().checkpoint_hint().is_none());

    // WHEN: an incremental snapshot selects that checkpoint.
    let updated = Snapshot::builder_from(snapshot.clone()).build(&engine)?;

    // THEN: the incremental snapshot reuses the published hint.
    assert_eq!(updated.log_segment().checkpoint_hint(), Some(&published));

    // WHEN: the snapshot that skipped new checkpoints publishes its own checkpoint.
    let next = ignored
        .clone()
        .create_checkpoint_writer(&engine)?
        .write_declarative_checkpoint(&engine)?;
    // THEN: only the returned snapshot retains the new hint, with its build policy preserved.
    assert_eq!(
        next.last_checkpoint_hint().unwrap().version,
        ignored.version()
    );
    assert!(next.skipped_new_checkpoints());
    assert_eq!(next.is_built_as_latest(), ignored.is_built_as_latest());
    assert_eq!(ignored.last_checkpoint_hint(), Some(&published));
    assert_eq!(snapshot.last_checkpoint_hint(), Some(&published));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_preserves_cached_multipart_hint_when_checkpoint_is_known()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a snapshot using a multipart checkpoint at its own version.
    let (url, _table) = copy_test_table("v1-multi-part-struct-stats-only")?;
    let engine = Arc::new(SyncEngine::new());
    let snapshot = Snapshot::builder_for(url).build(engine.as_ref())?;
    assert_eq!(snapshot.last_checkpoint_hint().unwrap().parts, Some(3));
    let original_hint = snapshot.last_checkpoint_hint().cloned();
    let original_segment = snapshot.log_segment().clone();
    let existing_part = &original_segment.listed.checkpoint_parts[0]
        .location
        .location;
    let hint_path = LastCheckpointHint::path(&original_segment.log_root)?;
    let original_bytes = file_bytes(engine.as_ref(), &hint_path)?;
    let writer = snapshot.clone().create_checkpoint_writer(engine.as_ref())?;
    let counted = CountingEngine::new(engine.clone());

    // WHEN: the public writer sees that the snapshot's version is already checkpointed.
    let error = writer.write_declarative_checkpoint(&counted).unwrap_err();

    // THEN: it identifies the existing part without I/O or changing the cached hint or replay.
    assert!(matches!(error, Error::Kernel(error)
        if matches!(error.without_backtrace(), KernelError::FileAlreadyExists(path)
            if path == existing_part.as_str())));
    counted.assert_no_io();
    assert_eq!(snapshot.last_checkpoint_hint(), original_hint.as_ref());
    assert_eq!(snapshot.log_segment(), &original_segment);
    assert_eq!(file_bytes(engine.as_ref(), &hint_path)?, original_bytes);
    Ok(())
}
