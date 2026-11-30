use ::test_utils::table_builder::{FeatureSet, LogState, TableConfig, TestTable, TestTableBuilder};
use bytes::Bytes;
use rstest::rstest;
use url::Url;

use crate::actions::{
    CHECKPOINT_METADATA_FIELD, DOMAIN_METADATA_FIELD, METADATA_FIELD, PROTOCOL_FIELD,
    SET_TRANSACTION_FIELD, SIDECAR_FIELD,
};
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::sync::SyncEngine;
use crate::path::ParsedLogPath;
use crate::schema::{DataType, schema, schema_ref};
use crate::transaction::UpdateTableOperation;
use crate::unit_test_utils::plans::{execute_plan as execute, json_rows};
use crate::{Engine, FileMeta, KernelResult, Snapshot, SnapshotRef};

pub(super) fn checkpoint_table(
    v2: bool,
    state: &str,
    structured_stats: Option<bool>,
) -> Result<(TestTable, SnapshotRef, SyncEngine), Box<dyn std::error::Error>> {
    let log_state = if state == "empty" {
        LogState::with_latest_version(0)
    } else {
        LogState::with_latest_version(2)
            .maybe_with_checkpoint_at((state == "predecessor").then_some(1))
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
    let builder = if state == "partitioned" {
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
    if state != "empty" {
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

fn file_bytes(engine: &dyn Engine, path: &Url) -> KernelResult<Bytes> {
    engine
        .storage_handler()
        .read_files(vec![(path.clone(), None)])?
        .next()
        .expect("expected one file read")
}

#[rstest]
#[case::v1_empty(false, "empty")]
#[case::v1_mixed(false, "mixed")]
#[case::v1_predecessor(false, "predecessor")]
#[case::v1_deletion_vector(false, "deletion_vector")]
#[case::v2_empty(true, "empty")]
#[case::v2_mixed(true, "mixed")]
#[case::v2_predecessor(true, "predecessor")]
#[case::v2_deletion_vector(true, "deletion_vector")]
#[case::v1_partitioned(false, "partitioned")]
#[case::v2_partitioned(true, "partitioned")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_plan_writes_actions_and_reloads_without_hint(
    #[case] v2: bool,
    #[case] state: &str,
    #[values(None, Some(false), Some(true))] structured_stats: Option<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V1 or V2 table with configured statistics and optional partitioning.
    let (table, mut snapshot, engine) = checkpoint_table(v2, state, structured_stats)?;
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
    let before = storage
        .list_from(&log, None)?
        .collect::<KernelResult<Vec<_>>>()?;
    let previous_hint = before
        .iter()
        .any(|file| file.location == hint_path)
        .then(|| file_bytes(&engine, &hint_path))
        .transpose()?;
    let expected = json_rows(
        &execute(&engine, writer.declarative_checkpoint_data_plan(&engine)?)?,
        false,
    )?;
    assert_eq!(
        expected.len(),
        (match state {
            "empty" => 2,
            "deletion_vector" => 7,
            _ => 6,
        }) + usize::from(v2),
    );
    let expected_adds = expected
        .iter()
        .filter(|row| row.get("add").is_some())
        .count();

    // WHEN: the checkpoint plan writes the retained actions without publishing a hint.
    let plan = writer.declarative_checkpoint_plan(&engine)?;
    assert_eq!(
        plan.schema,
        schema_ref! {
            nullable "statistics": (schema! {
                not_null "numActions": LONG,
                not_null "sizeInBytes": LONG,
                not_null "numOfAddFiles": LONG,
            }),
            nullable "root": (schema! {
                not_null "location": STRING,
                not_null "size": LONG,
                not_null "lastModified": LONG,
                not_null "checkpointSchema": STRING,
            }),
            (&PROTOCOL_FIELD),
            (&METADATA_FIELD),
            (&CHECKPOINT_METADATA_FIELD),
            (&SET_TRANSACTION_FIELD),
            (&DOMAIN_METADATA_FIELD),
            (&SIDECAR_FIELD),
            nullable "hintCounts": (schema! {
                not_null "numNonFileActions": LONG,
                not_null "numSidecars": LONG,
            }),
        },
    );
    let batches = execute(&engine, plan)?;
    let rows = json_rows(&batches, false)?;
    let expected_non_file_actions = 2 + usize::from(v2) + if state == "empty" { 0 } else { 2 };
    assert_eq!(rows.len(), 3 + expected_non_file_actions);
    let counts = rows.iter().find_map(|row| row.get("hintCounts")).unwrap();
    assert_eq!(counts["numNonFileActions"], expected_non_file_actions);
    assert_eq!(counts["numSidecars"], 0);
    let checkpoint_metadata = rows
        .iter()
        .filter_map(|row| row.get("checkpointMetadata"))
        .collect::<Vec<_>>();
    assert_eq!(checkpoint_metadata.len(), usize::from(v2));
    if let Some(metadata) = checkpoint_metadata.first() {
        assert_eq!(metadata["version"], snapshot.version());
    }
    let root = rows.iter().find_map(|row| row.get("root")).unwrap();
    let statistics = rows.iter().find_map(|row| row.get("statistics")).unwrap();
    let descriptor = FileMeta::new(
        Url::parse(root["location"].as_str().unwrap())?,
        root["lastModified"].as_i64().unwrap(),
        root["size"].as_u64().unwrap(),
    );
    assert_eq!(descriptor.location, writer.checkpoint_path()?);
    assert_eq!(
        statistics["numActions"].as_u64(),
        Some(expected.len() as u64)
    );
    assert_eq!(
        statistics["numOfAddFiles"].as_u64(),
        Some(expected_adds as u64)
    );
    assert_eq!(statistics["sizeInBytes"].as_u64(), Some(descriptor.size));
    assert_eq!(
        expected_adds,
        match state {
            "empty" => 0,
            "deletion_vector" => 2,
            _ => 1,
        }
    );
    let stored = storage
        .list_from(&log, None)?
        .find(|file| {
            file.as_ref()
                .is_ok_and(|file| file.location == descriptor.location)
        })
        .expect("the completed descriptor must describe a stored file")?;
    assert_eq!(descriptor, stored);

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
        state == "partitioned" && structured_stats.unwrap_or(false),
    );
    let DataType::Struct(remove) = disk_schema.field("remove").unwrap().data_type() else {
        panic!("remove must be a struct");
    };
    assert!(remove.field("stats").is_none());
    assert!(remove.field("tags").is_none());
    let persisted = engine
        .parquet_handler()
        .read_parquet_files(&[descriptor], disk_schema, None)?
        .map(|data| data?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    let actual = json_rows(&persisted, false)?;
    assert_eq!(actual, expected);
    let checkpoint_metadata = actual
        .iter()
        .filter_map(|row| row.get("checkpointMetadata"))
        .collect::<Vec<_>>();
    assert_eq!(checkpoint_metadata.len(), usize::from(v2));
    if let Some(metadata) = checkpoint_metadata.first() {
        assert_eq!(metadata["version"], snapshot.version());
    }
    assert!(actual.iter().all(|row| row.get("sidecar").is_none()));
    if state == "deletion_vector" {
        let file = actual
            .iter()
            .find(|row| row["add"]["path"] == "dv.parquet")
            .unwrap();
        assert_eq!(file["add"]["deletionVector"]["cardinality"], 1);
        let stats: serde_json::Value =
            serde_json::from_str(file["add"]["stats"].as_str().unwrap())?;
        assert_eq!(stats["numRecords"], 2);
    }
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

    if let Some(previous) = previous_hint {
        assert_eq!(file_bytes(&engine, &hint_path)?, previous);
        // Exercise checkpoint discovery without the source fixture's older hint.
        storage.delete(&hint_path)?;
    }
    assert!(
        storage
            .list_from(&log, None)?
            .all(|file| file.unwrap().location != hint_path)
    );

    // Retain the target commit for timestamp lookup; older history cannot mask the checkpoint.
    for file in storage.list_from(&log, None)? {
        let file = file?;
        if ParsedLogPath::new(file.clone()).is_some_and(|path| path.version < snapshot.version()) {
            storage.delete(&file.location)?;
        }
    }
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
