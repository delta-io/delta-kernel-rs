use std::sync::Arc;

use ::test_utils::table_builder::{FeatureSet, LogState, TableConfig, TestTable, TestTableBuilder};
use bytes::Bytes;
use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

use crate::checkpoint::CheckpointWriter;
use crate::committer::FileSystemCommitter;
use crate::engine::PanicEngine;
use crate::engine::arrow_conversion::TryFromArrow as _;
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::sync::SyncEngine;
use crate::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use crate::path::ParsedLogPath;
use crate::plans::Operation;
use crate::plans::ir::nodes::{FILE_META_SCHEMA, Operator};
use crate::schema::{DataType, StructType, schema_ref};
use crate::transaction::UpdateTableOperation;
use crate::unit_test_utils::plans::json_rows;
use crate::{Engine, FileMeta, KernelResult, Snapshot, SnapshotRef};

fn checkpoint_table(
    state: &str,
) -> Result<(TestTable, SnapshotRef, SyncEngine), Box<dyn std::error::Error>> {
    let log_state = if state == "empty" {
        LogState::with_latest_version(0)
    } else {
        LogState::with_latest_version(2)
            .maybe_with_checkpoint_at((state == "predecessor").then_some(1))
    };
    let builder = TestTableBuilder::new()
        .with_features(FeatureSet::new().domain_metadata())
        .with_log_state(log_state)
        .with_data(1, 1);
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

fn canonical_actions(mut rows: Vec<Value>) -> Vec<Value> {
    for row in &mut rows {
        row.as_object_mut()
            .unwrap()
            .retain(|_, value| !value.is_null());
        row.sort_all_objects();
    }
    rows.sort_by_cached_key(Value::to_string);
    rows
}

fn reconciled_rows(writer: &CheckpointWriter, engine: &dyn Engine) -> KernelResult<Vec<Value>> {
    let batches = writer
        .checkpoint_data(engine)?
        .map(|batch| batch?.apply_selection_vector()?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    let mut rows = json_rows(&batches, false)?;
    // The physical checkpoint clears dataChange and omits tombstone stats and tags.
    for row in &mut rows {
        for name in ["add", "remove"] {
            if let Some(action) = row.get_mut(name).and_then(Value::as_object_mut) {
                action.insert("dataChange".into(), false.into());
                if name == "remove" {
                    action.remove("stats");
                    action.remove("tags");
                }
            }
        }
    }
    Ok(canonical_actions(rows))
}

#[rstest]
#[case::empty("empty")]
#[case::mixed("mixed")]
#[case::predecessor("predecessor")]
#[case::null_native_stats("native_stats")]
#[case::variant_native_and_json_stats("variant_stats")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_plan_writes_actions_and_reloads_without_hint(
    #[case] state: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_table, snapshot, engine) = if matches!(state, "native_stats" | "variant_stats") {
        crate::checkpoint::plan::tests::checkpoint_representation_table(
            true,
            false,
            state == "variant_stats",
        )
        .await?
    } else {
        checkpoint_table(state)?
    };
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
    let mut expected = reconciled_rows(&writer, &engine)?;
    assert_eq!(
        expected.len(),
        match state {
            "empty" => 2,
            "native_stats" | "variant_stats" => 7,
            _ => 6,
        }
    );
    let expected_adds = expected
        .iter()
        .filter(|row| row.get("add").is_some())
        .count();

    let plan = writer.declarative_checkpoint_plan(&engine)?;
    assert_eq!(
        plan.schema,
        schema_ref! {
            ..(FILE_META_SCHEMA.fields()),
            not_null "numActions": LONG,
            not_null "numOfAddFiles": LONG,
        },
    );
    let mut writes = plan.nodes.iter().filter_map(|node| match &node.op {
        Operator::WriteParquet(write) => Some(write),
        _ => None,
    });
    let write = writes.next().expect("the plan must write a checkpoint");
    assert!(
        writes.next().is_none(),
        "the shared write must execute once"
    );
    let input_schema = write.write_schema.clone();
    assert_ne!(input_schema, *FILE_META_SCHEMA);
    assert!(input_schema.field("location").is_none());
    assert!(input_schema.field("numActions").is_none());

    let executor = engine.require_plan_executor()?;
    let batches = executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?
        .map(|batch| batch?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    let rows = json_rows(&batches, false)?;
    assert_eq!(rows.len(), 1);
    let root = &rows[0];
    let descriptor = FileMeta::new(
        Url::parse(root["location"].as_str().unwrap())?,
        root["last_modified"].as_i64().unwrap(),
        root["size"].as_u64().unwrap(),
    );
    assert_eq!(descriptor.location, writer.checkpoint_path()?);
    let completed = file_bytes(&engine, &descriptor.location)?;
    assert_eq!(descriptor.size, completed.len() as u64);
    assert_eq!(root["numActions"].as_u64(), Some(expected.len() as u64));
    assert_eq!(root["numOfAddFiles"].as_u64(), Some(expected_adds as u64));
    let stored = storage
        .list_from(&log, None)?
        .find(|file| {
            file.as_ref()
                .is_ok_and(|file| file.location == descriptor.location)
        })
        .expect("the completed descriptor must describe a stored file")?;
    assert_eq!(descriptor, stored);

    let reader = ParquetRecordBatchReaderBuilder::try_new(completed)?;
    let disk_schema = Arc::new(StructType::try_from_arrow(reader.schema().clone())?);
    assert_eq!(disk_schema, input_schema);
    assert!(
        disk_schema
            .field_at(&crate::expressions::column_name!("add.stats_parsed"))
            .is_err()
    );
    let DataType::Struct(remove) = disk_schema.field("remove").unwrap().data_type() else {
        panic!("remove must be a struct");
    };
    assert!(remove.field("stats").is_none());
    assert!(remove.field("tags").is_none());
    let persisted = reader.build()?.collect::<Result<Vec<_>, _>>()?;
    let actual = canonical_actions(json_rows(&persisted, false)?);
    if matches!(state, "native_stats" | "variant_stats") {
        for (path, bound) in [("json.parquet", 40), ("sparse.parquet", 50)] {
            let fallback = actual
                .iter()
                .find(|row| row["add"]["path"] == path)
                .unwrap();
            let raw_stats = fallback["add"]["stats"]
                .as_str()
                .expect("JSON statistics must survive incomplete native statistics");
            let stats: Value = serde_json::from_str(raw_stats)?;
            assert_eq!(stats["numRecords"], 10);
            assert_eq!(stats["minValues"]["value"], bound);
            assert_eq!(stats["maxValues"]["value"], bound);
            assert_eq!(stats["minValues"]["part_int"], bound + 100);
            assert_eq!(fallback["add"]["deletionVector"]["cardinality"], 1);
            assert!(raw_stats.starts_with(' ') && raw_stats.ends_with(' '));
        }
    }
    let mut comparable = actual.clone();
    if matches!(state, "native_stats" | "variant_stats") {
        for row in &mut expected {
            let bound = match row["add"]["path"].as_str() {
                Some("native.parquet") => 10,
                Some("base.parquet") => 200,
                _ => continue,
            };
            let mut stats = json!({"numRecords":10,"nullCount":{"value":0},
                "minValues":{"value":bound},"maxValues":{"value":bound}});
            if state == "variant_stats" {
                stats["nullCount"]["col"] = json!(2);
            }
            row["add"]["stats"] = stats;
        }
        for row in &mut comparable {
            if matches!(
                row["add"]["path"].as_str(),
                Some("native.parquet" | "base.parquet")
            ) {
                row["add"]["stats"] = serde_json::from_str(row["add"]["stats"].as_str().unwrap())?;
            }
        }
        expected.sort_by_cached_key(Value::to_string);
        comparable.sort_by_cached_key(Value::to_string);
    }
    assert_eq!(comparable, expected);
    if matches!(state, "native_stats" | "variant_stats") {
        let native = actual
            .iter()
            .find(|row| row["add"]["path"] == "native.parquet")
            .unwrap();
        let stats: Value = serde_json::from_str(native["add"]["stats"].as_str().unwrap())?;
        assert_eq!(stats["numRecords"], 10);
        assert_eq!(stats["minValues"]["value"], 10);
        assert_eq!(stats["maxValues"]["value"], 10);
        if state == "variant_stats" {
            assert_eq!(stats["nullCount"]["col"], 2);
            assert!(stats["minValues"].get("col").is_none());
            assert!(stats["maxValues"].get("col").is_none());
        }
        assert_eq!(native["add"]["deletionVector"]["cardinality"], 1);
        let original = actual
            .iter()
            .find(|row| row["add"]["path"] == "base.parquet")
            .unwrap();
        let stats: Value = serde_json::from_str(original["add"]["stats"].as_str().unwrap())?;
        assert_eq!(stats["minValues"]["value"], 200);
        assert_eq!(stats["maxValues"]["value"], 200);
        assert!(stats["minValues"].get("part_int").is_none());
        if state == "variant_stats" {
            assert_eq!(stats["nullCount"]["col"], 2);
            assert!(stats["minValues"].get("col").is_none());
            assert!(stats["maxValues"].get("col").is_none());
        }
        assert_eq!(expected_adds, 5);
    }
    for row in &actual {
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
    let mut reloaded_rows = reconciled_rows(
        &reloaded.clone().create_checkpoint_writer(&engine)?,
        &engine,
    )?;
    if matches!(state, "native_stats" | "variant_stats") {
        for row in &mut reloaded_rows {
            if matches!(
                row["add"]["path"].as_str(),
                Some("native.parquet" | "base.parquet")
            ) {
                row["add"]["stats"] = serde_json::from_str(row["add"]["stats"].as_str().unwrap())?;
            }
        }
        reloaded_rows.sort_by_cached_key(Value::to_string);
    }
    if matches!(state, "native_stats" | "variant_stats") {
        for (path, bound) in [("json.parquet", 40), ("sparse.parquet", 50)] {
            let fallback = reloaded_rows
                .iter()
                .find(|row| row["add"]["path"] == path)
                .unwrap();
            let stats: Value = serde_json::from_str(fallback["add"]["stats"].as_str().unwrap())?;
            assert_eq!(stats["numRecords"], 10);
            assert_eq!(stats["minValues"]["value"], bound);
            assert_eq!(fallback["add"]["deletionVector"]["cardinality"], 1);
        }
    }
    assert_eq!(reloaded_rows, expected);
    if matches!(state, "mixed" | "predecessor") {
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
#[case::v2(true, false, "This plan requires a V1 checkpoint writer")]
#[case::v1_structured_stats(false, true, "V1 checkpoint plans require JSON-only statistics")]
fn checkpoint_rejects_unsupported_output_before_engine_access(
    #[case] v2: bool,
    #[case] structured_stats: bool,
    #[case] expected_error: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let builder = TestTableBuilder::new()
        .with_table_config(TableConfig::new().write_stats_as_struct(structured_stats));
    let table = if v2 {
        builder.with_features(FeatureSet::new().v2_checkpoint())
    } else {
        builder
    }
    .build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let log = snapshot.log_segment().log_root.clone();
    let before = engine
        .storage_handler()
        .list_from(&log, None)?
        .collect::<KernelResult<Vec<_>>>()?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    ::test_utils::assert_result_error_with_message(
        writer.declarative_checkpoint_data_plan(&PanicEngine),
        expected_error,
    );
    ::test_utils::assert_result_error_with_message(
        writer.declarative_checkpoint_plan(&PanicEngine),
        expected_error,
    );
    assert_eq!(
        engine
            .storage_handler()
            .list_from(&log, None)?
            .collect::<KernelResult<Vec<_>>>()?,
        before
    );
    Ok(())
}
