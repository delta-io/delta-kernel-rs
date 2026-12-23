use std::sync::Arc;

use ::test_utils::table_builder::{
    FeatureSet, LogState, TableConfig, TestTable, TestTableBuilder, clustered,
};
use bytes::Bytes;
use rstest::rstest;
use url::Url;

use super::CHECKPOINT_SCHEMA_THRESHOLD;
use crate::actions::CHECKPOINT_METADATA_FIELD;
use crate::checkpoint::tests::checkpoint_batches;
use crate::checkpoint::{CheckpointSpec, SelectedCheckpointType, V2CheckpointConfig};
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::sync::SyncEngine;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::parquet::basic::Compression;
use crate::parquet::file::reader::{FileReader as _, SerializedFileReader};
use crate::path::ParsedLogPath;
use crate::plans::PlanBuilder;
use crate::schema::{DataType, schema_ref};
use crate::snapshot::CheckpointWriteResult;
use crate::transaction::UpdateTableOperation;
use crate::unit_test_utils::load_test_table;
use crate::unit_test_utils::plans::{execute_plan as execute, json_rows};
use crate::{Engine, Error, KernelError, KernelResult, Snapshot, SnapshotRef};

pub(super) fn checkpoint_table(
    state: &str,
    structured_stats: Option<bool>,
) -> Result<(TestTable, SnapshotRef, SyncEngine), Box<dyn std::error::Error>> {
    let v2 = state.starts_with("v2_");
    let empty = matches!(state, "empty" | "oversized_schema" | "v2_empty");
    let predecessor = match state {
        "predecessor" => Some(1),
        "v2_predecessor" => Some(2),
        _ => None,
    };
    let log_state = if empty {
        LogState::with_latest_version(0)
    } else {
        LogState::with_latest_version(2)
            .maybe_with_checkpoint_at(predecessor)
            .with_sidecars_if_enabled(Some(1))
    };
    let features = FeatureSet::new().domain_metadata().deletion_vectors();
    let builder = TestTableBuilder::new()
        .with_features(if v2 {
            features.v2_checkpoint()
        } else {
            features
        })
        .with_log_state(log_state)
        .with_data(1, 1);
    let builder = if state == "oversized_schema" {
        let name = "x".repeat(CHECKPOINT_SCHEMA_THRESHOLD);
        let schema = ::test_utils::table_builder::partitioned_schema();
        let field = schema.field("part_long").unwrap().with_name(name.clone());
        builder
            .with_schema(schema.add([field])?.project(&["value", name.as_str()])?)
            .with_partition_columns([name])
    } else if state == "v2_clustered" {
        builder.with_data_layout(clustered())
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
            transaction.stage_file_removals(metadata?.scan_files);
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
    assert!(updated.cached_checkpoint_info().unwrap().is_some());
    let (retry, _) = snapshot.checkpoint(&plan_only, None)?;
    assert_eq!(retry, CheckpointWriteResult::AlreadyExists);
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
        (_, snapshot) = snapshot.write_checksum(&engine)?;
        assert!(snapshot.crc_at_version().is_some());
    }
    if state == "predecessor" {
        let predecessor = Snapshot::builder_for(table.table_root())
            .at_version(1)
            .build(&engine)?;
        predecessor.write_checksum(&engine)?;
        snapshot = Snapshot::builder_for(table.table_root())
            .with_incremental_crc_replay(crate::snapshot::IncrementalReplay::Disabled)
            .build(&engine)?;
        assert_eq!(snapshot.base_crc().unwrap().version, 1);
        assert!(snapshot.crc_at_version().is_none());
        let info = snapshot.checkpoint_info(&engine)?.unwrap();
        assert_eq!(info.last_checkpoint().version, 1);
    }
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    let log = snapshot.log_segment().log_root.clone();
    let hint_path = log.join("_last_checkpoint")?;
    let storage = engine.storage_handler();
    let expected = json_rows(&checkpoint_batches(&writer, &engine, true)?, false)?;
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
    let original_cache = snapshot.cached_checkpoint_info().cloned();
    // WHEN: the explicit plan API writes the checkpoint and its hint together.
    let published = writer.write_declarative_checkpoint(&engine)?;

    // THEN: only the returned snapshot adopts the written checkpoint and its cached metadata.
    assert_eq!(snapshot.log_segment(), &original_segment);
    assert_eq!(snapshot.cached_checkpoint_info(), original_cache.as_ref());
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
        published.base_crc().map(Arc::as_ptr),
        snapshot.crc_at_version().map(Arc::as_ptr)
    );

    let descriptor = storage.head(&writer.checkpoint_path()?)?;
    let stored = descriptor.clone();
    let segment = published.log_segment();
    let original = original_segment.listed;
    assert_eq!(segment.checkpoint_version, Some(snapshot.version()));
    assert_eq!(
        segment.listed,
        crate::log_segment_files::LogSegmentFiles {
            checkpoint_parts: vec![ParsedLogPath::new(stored.clone()).unwrap()],
            latest_commit_file: original.latest_commit_file,
            max_published_version: original.max_published_version,
            latest_crc_file: original
                .latest_crc_file
                .filter(|crc| crc.version == snapshot.version()),
            ..Default::default()
        }
    );
    let counted =
        CountingEngine::new_no_io(Arc::new(SyncEngine::new_with_store(table.store().clone())));
    let info = published.checkpoint_info(&counted)?.unwrap();
    assert_eq!(info.checkpoint_type(), SelectedCheckpointType::V1);
    assert!(info.sidecars.is_empty());
    assert_eq!(info.size_in_bytes(), stored.size);
    if state == "predecessor" {
        let info = snapshot.checkpoint_info(&counted)?.unwrap();
        assert_eq!(info.last_checkpoint().version, 1);
        assert_eq!(snapshot.base_crc().unwrap().version, 1);
    }
    let disk_schema = engine
        .parquet_handler()
        .read_parquet_footer(&descriptor)?
        .schema;
    assert_eq!(info.leaf_schema(), &disk_schema);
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
    assert_eq!(info.last_checkpoint(), &hint);
    assert_eq!(segment.checkpoint_hint(), Some(&hint));
    let exported = published.to_snapshot_hint()?;
    assert_eq!(exported.version(), snapshot.version());
    assert_eq!(exported.checkpoint_type(), Some(SelectedCheckpointType::V1));
    assert_eq!(exported.last_checkpoint_hint(), Some(&hint));
    assert_eq!(exported.log_segment_files(), &segment.listed);
    assert_eq!(exported.crc(), snapshot.crc_at_version().map(Arc::as_ref));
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
    let reloaded_writer = published.clone().create_checkpoint_writer(&engine)?;
    let reloaded_rows = json_rows(&checkpoint_batches(&reloaded_writer, &engine, true)?, false)?;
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
#[case::empty("v2_empty", None)]
#[case::with_sidecars("v2_mixed", None)]
#[case::clustered("v2_clustered", None)]
#[case::inline("v2_mixed", Some(V2CheckpointConfig::NoSidecar))]
#[case::predecessor("v2_predecessor", Some(V2CheckpointConfig::WithSidecar {
    file_actions_per_sidecar_hint: None,
}))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_writes_v2_with_only_a_plan_executor(
    #[case] state: &str,
    #[case] layout: Option<V2CheckpointConfig>,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V2 snapshot and an engine that only allows declarative I/O.
    let (table, snapshot, engine) = checkpoint_table(state, None)?;
    let version = snapshot.version();
    let inline = matches!(layout, Some(V2CheckpointConfig::NoSidecar));
    let spec = layout.map(CheckpointSpec::V2);
    let no_io = Arc::new(CountingEngine::new_no_io(Arc::new(SyncEngine::new())));
    let plan_only =
        DelegatingEngine::new(no_io.clone()).with_plan_executor(engine.require_plan_executor()?);

    if state == "v2_clustered" {
        snapshot.clone().create_checkpoint_writer(&plan_only)?;
    }
    // WHEN: checkpointing publishes the root, its sidecars (if requested), and the hint.
    let (result, updated) = snapshot.checkpoint(&plan_only, spec.as_ref())?;

    // THEN: the hint covers the whole checkpoint; the tags count only sidecar actions and bytes.
    no_io.assert_no_io();
    assert_eq!(result, CheckpointWriteResult::Written);
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    let expected = json_rows(&checkpoint_batches(&writer, &engine, true)?, false)?;
    let segment = updated.log_segment();
    assert_eq!(segment.checkpoint_version, Some(version));
    let root = &segment.listed.checkpoint_parts[0];
    let log = &segment.log_root;
    assert_eq!(
        root.location.location,
        log.join(&format!("{version:020}.checkpoint.parquet"))?
    );
    let hint_path = log.join("_last_checkpoint")?;
    let hint: LastCheckpointHint = serde_json::from_slice(&file_bytes(&engine, &hint_path)?)?;
    assert!(hint.applies_to(std::slice::from_ref(root)));
    assert_eq!(segment.checkpoint_hint(), Some(&hint));
    assert_eq!(updated.cached_checkpoint_info().is_some(), inline);
    let storage = engine.storage_handler();
    let info = updated.checkpoint_info(&engine)?.unwrap();
    let sidecars = &info.sidecars;
    let sidecar_bytes: u64 = sidecars.iter().map(|file| file.size).sum();
    let actions = expected.len() + 1 + sidecars.len();
    assert_eq!(sidecars.is_empty(), version == 0 || inline);
    if !inline {
        let schema = schema_ref! { (&CHECKPOINT_METADATA_FIELD) };
        let plan = PlanBuilder::scan_parquet([root.location.clone()], &[], schema)?.build()?;
        let manifest = json_rows(&execute(&engine, plan)?, false)?;
        let metadata = manifest
            .iter()
            .find_map(|row| row.get("checkpointMetadata"))
            .unwrap();
        let file_actions = expected
            .iter()
            .filter(|row| row.get("add").is_some() || row.get("remove").is_some())
            .count();
        let tags = &metadata["tags"];
        assert_eq!(tags["sidecarNumActions"], file_actions.to_string());
        assert_eq!(tags["sidecarSizeInBytes"], sidecar_bytes.to_string());
    }
    assert_eq!(hint.num_of_add_files, Some(i64::from(version != 0)));
    if version != 0 {
        let file = sidecars.first().unwrap_or(&root.location);
        let reader = SerializedFileReader::new(file_bytes(&engine, &file.location)?)?;
        let group = reader.metadata().row_group(0);
        assert_eq!(group.column(0).compression(), Compression::SNAPPY);
        assert!(
            group
                .columns()
                .iter()
                .any(|c| c.column_path().string().starts_with("add.stats_parsed."))
        );
    }
    assert_eq!(hint.size, actions as i64);
    assert_eq!(
        hint.size_in_bytes,
        Some((root.location.size + sidecar_bytes) as i64)
    );
    assert!(hint.v2_checkpoint().is_none());

    // WHEN: the caller retries with the original snapshot.
    let (result, unchanged) = snapshot.checkpoint(&plan_only, spec.as_ref())?;
    // THEN: the existing root wins.
    assert_eq!(result, CheckpointWriteResult::AlreadyExists);
    assert!(Arc::ptr_eq(&snapshot, &unchanged));

    // WHEN: older commits and the hint are gone.
    for file in storage.list_from(log, None)? {
        let file = file?;
        if ParsedLogPath::new(file.clone()).is_some_and(|path| path.version < version) {
            storage.delete(&file.location)?;
        }
    }
    storage.delete(&hint_path)?;
    let reloaded = Snapshot::builder_for(table.table_root()).build(&engine)?;
    // THEN: reloading uses the written checkpoint for file and non-file state.
    assert_eq!(reloaded.log_segment().checkpoint_version, Some(version));
    let reloaded_writer = reloaded.create_checkpoint_writer(&engine)?;
    let reloaded_rows = json_rows(&checkpoint_batches(&reloaded_writer, &engine, true)?, false)?;
    assert_eq!(reloaded_rows, expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_snapshot_reuses_published_hint_and_can_publish_its_own()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a snapshot that has published its checkpoint after construction.
    let (table, snapshot, engine) = checkpoint_table("mixed", None)?;
    let snapshot = snapshot
        .create_checkpoint_writer(&engine)?
        .write_declarative_checkpoint(&engine)?;
    let published = snapshot.log_segment().checkpoint_hint().unwrap();
    ::test_utils::add_commit(
        table.table_root(),
        table.store().as_ref(),
        snapshot.version() + 1,
        r#"{"commitInfo":{}}"#.to_string(),
    )
    .await?;

    // WHEN: refresh advances the snapshot under either checkpoint policy.
    let ignored = Snapshot::builder_from(snapshot.clone())
        .skip_new_checkpoints()
        .build(&engine)?;
    let updated = Snapshot::builder_from(snapshot.clone()).build(&engine)?;

    // THEN: both keep the already selected checkpoint and its hint.
    assert_eq!(ignored.log_segment().checkpoint_hint(), Some(published));
    assert_eq!(updated.log_segment().checkpoint_hint(), Some(published));
    assert!(ignored.skipped_new_checkpoints());

    // WHEN: the snapshot that skipped new checkpoints publishes its own checkpoint.
    let next = ignored
        .clone()
        .create_checkpoint_writer(&engine)?
        .write_declarative_checkpoint(&engine)?;
    // THEN: only the returned snapshot retains the new hint, with its build policy preserved.
    assert_eq!(
        next.log_segment().checkpoint_hint().unwrap().version,
        ignored.version()
    );
    assert!(next.skipped_new_checkpoints());
    assert_eq!(next.is_built_as_latest(), ignored.is_built_as_latest());
    assert_eq!(ignored.log_segment().checkpoint_hint(), Some(published));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_preserves_cached_multipart_hint_when_checkpoint_is_known()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a snapshot using a multipart checkpoint at its own version.
    let (engine, snapshot, _table) = load_test_table("v1-multi-part-struct-stats-only")?;
    assert_eq!(
        snapshot.log_segment().checkpoint_hint().unwrap().parts,
        Some(3)
    );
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
    assert_eq!(snapshot.log_segment(), &original_segment);
    assert_eq!(file_bytes(engine.as_ref(), &hint_path)?, original_bytes);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refresh_keeps_newer_hint_when_adopting_an_intermediate_checkpoint()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: the hint points to v4, beyond the checkpoint selected during refresh.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(4).with_checkpoint_at([2, 4]))
        .build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let start = Snapshot::builder_for(table.table_root())
        .at_version(1)
        .build(&engine)?;
    let snapshot = Snapshot::builder_from(start).at_version(3).build(&engine)?;
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(2));
    let path = LastCheckpointHint::path(&snapshot.log_segment().log_root)?;
    let before = file_bytes(&engine, &path)?;

    // WHEN: the refreshed snapshot writes v3.
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    let returned = writer.write_declarative_checkpoint(&engine)?;

    // THEN: the checkpoint exists, but publication skips the newer hint.
    engine.storage_handler().head(&writer.checkpoint_path()?)?;
    assert!(Arc::ptr_eq(&snapshot, &returned));
    assert_eq!(file_bytes(&engine, &path)?, before);
    Ok(())
}
