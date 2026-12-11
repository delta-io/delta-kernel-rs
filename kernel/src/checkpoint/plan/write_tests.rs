use std::sync::Arc;

use ::test_utils::table_builder::{
    FeatureSet, LogState, TableConfig, TestTable, TestTableBuilder, clustered,
};
use bytes::Bytes;
use rstest::rstest;
use url::Url;

use super::CHECKPOINT_SCHEMA_THRESHOLD;
use crate::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::sync::SyncEngine;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::path::ParsedLogPath;
use crate::schema::DataType;
use crate::snapshot::CheckpointWriteResult;
use crate::transaction::UpdateTableOperation;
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
            .build(&engine, Box::new(FileSystemCommitter::new()))?;
        for metadata in scan.scan_metadata(&engine)? {
            transaction.remove_files(metadata?.scan_files);
        }
        snapshot = transaction.commit(&engine)?.unwrap_post_commit_snapshot();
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
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    let log = snapshot.log_segment().log_root.clone();
    let hint_path = log.join("_last_checkpoint")?;
    let storage = engine.storage_handler();
    let expected = json_rows(
        &execute(&engine, writer.declarative_checkpoint_data_plan(&engine)?)?,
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

    // WHEN: the explicit plan API writes the checkpoint and its hint together.
    writer.write_declarative_checkpoint(&engine)?;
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
        &execute(
            &engine,
            reloaded_writer.declarative_checkpoint_data_plan(&engine)?,
        )?,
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
#[case::empty(0, None, false)]
#[case::with_sidecars(2, None, false)]
#[case::clustered(2, None, true)]
#[case::inline(2, Some(CheckpointSpec::V2(V2CheckpointConfig::NoSidecar)), false)]
#[case::parquet_root(2, Some(CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
    file_actions_per_sidecar_hint: None,
})), false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_writes_v2_with_only_a_plan_executor(
    #[case] version: u64,
    #[case] spec: Option<CheckpointSpec>,
    #[case] clustering: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V2 snapshot and an engine that only allows declarative I/O.
    let builder = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .with_log_state(LogState::with_latest_version(version))
        .with_data(1, 1);
    let table = if clustering {
        builder.with_data_layout(clustered())
    } else {
        builder
    }
    .build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let no_io = Arc::new(CountingEngine::new_no_io(Arc::new(SyncEngine::new())));
    let plan_only =
        DelegatingEngine::new(no_io.clone()).with_plan_executor(engine.require_plan_executor()?);

    // WHEN: checkpointing publishes the root, its sidecars (if requested), and the hint.
    let json_root = spec.is_none();
    let (result, updated) = snapshot.checkpoint(&plan_only, spec.as_ref())?;

    // THEN: the hint counts every action and byte exactly once and matches the selected root.
    no_io.assert_no_io();
    assert!(matches!(result, CheckpointWriteResult::Written));
    let segment = updated.log_segment();
    assert_eq!(segment.checkpoint_version, Some(version));
    let root = &segment.listed.checkpoint_parts[0];
    let log = &segment.log_root;
    let hint_path = log.join("_last_checkpoint")?;
    let hint: LastCheckpointHint = serde_json::from_slice(&file_bytes(&engine, &hint_path)?)?;
    assert!(hint.applies_to(std::slice::from_ref(root)));
    let mut bytes = file_bytes(&engine, &root.location.location)?.len();
    let mut actions = version as i64 + 3 + i64::from(clustering);
    assert_eq!(hint.num_of_add_files, Some(version as i64));
    assert_eq!(hint.v2_checkpoint().is_some(), json_root);
    let storage = engine.storage_handler();
    if let Some(v2) = hint.v2_checkpoint() {
        assert_eq!(v2.size_in_bytes, Some(bytes as i64));
        let root_bytes = file_bytes(&engine, &root.location.location)?;
        let rows: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&root_bytes)
            .into_iter()
            .collect::<serde_json::Result<_>>()?;
        let metadata: Vec<_> = rows
            .iter()
            .filter_map(|row| row.get("checkpointMetadata"))
            .collect();
        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata[0]["version"].as_u64(), Some(version));
        let tags = &metadata[0]["tags"];
        assert_eq!(tags["sidecarNumActions"], version.to_string());
        assert_eq!(tags["numOfAddFiles"], version.to_string());
        assert!(rows.iter().all(|row| row.get("add").is_none()));
        let sidecars: Vec<_> = rows.iter().filter_map(|row| row.get("sidecar")).collect();
        assert!(!sidecars.is_empty());
        assert_eq!(v2.sidecar_files.as_ref().unwrap().len(), sidecars.len());
        assert_eq!(
            v2.non_file_actions.as_ref().unwrap().len(),
            rows.len() - sidecars.len()
        );
        actions += sidecars.len() as i64;
        for sidecar in sidecars {
            let path = log
                .join("_sidecars/")?
                .join(sidecar["path"].as_str().unwrap())?;
            let sidecar_bytes = file_bytes(&engine, &path)?.len();
            assert_eq!(sidecar["sizeInBytes"].as_u64(), Some(sidecar_bytes as u64));
            bytes += sidecar_bytes;
        }
        assert_eq!(
            tags["sidecarSizeInBytes"],
            (bytes - root_bytes.len()).to_string()
        );
    } else if matches!(
        spec,
        Some(CheckpointSpec::V2(V2CheckpointConfig::WithSidecar { .. }))
    ) {
        for file in storage.list_from(&log.join("_sidecars/")?, None)? {
            let file = file?;
            actions += 1;
            bytes += file.size as usize;
        }
    }
    assert_eq!(hint.size, actions);
    assert_eq!(hint.size_in_bytes, Some(bytes as i64));

    // THEN: the written checkpoint supplies live files after older commits and the hint are gone.
    for file in storage.list_from(log, None)? {
        let file = file?;
        if ParsedLogPath::new(file.clone()).is_some_and(|path| path.version < version) {
            storage.delete(&file.location)?;
        }
    }
    storage.delete(&hint_path)?;
    let reloaded = Snapshot::builder_for(table.table_root()).build(&engine)?;
    for snapshot in [updated, reloaded] {
        assert_eq!(snapshot.log_segment().checkpoint_version, Some(version));
        let scan = snapshot.scan_builder().build()?;
        let mut count = 0;
        for metadata in scan.scan_metadata(&engine)? {
            count = metadata?.visit_scan_files(count, |count, _file| *count += 1)?;
        }
        assert_eq!(count, version);
    }
    Ok(())
}
