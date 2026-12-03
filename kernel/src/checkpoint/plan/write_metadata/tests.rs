use std::sync::Arc;

use ::test_utils::table_builder::{FeatureSet, LogState, TableConfig, TestTable, TestTableBuilder};
use bytes::Bytes;
use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

use super::CHECKPOINT_SCHEMA_THRESHOLD;
use crate::arrow::array::StringArray;
use crate::arrow::record_batch::RecordBatch;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::path::ParsedLogPath;
use crate::plans::{IoOperation, Operation, PlanResult};
use crate::schema::{DataType, StructField, StructType, schema, schema_ref};
use crate::{
    Engine, EngineData, Error, FileMeta, KernelError, KernelResult, Snapshot, SnapshotRef,
};

fn checkpoint_table(
    state: &str,
    oversized_schema: bool,
) -> Result<(TestTable, SnapshotRef, SyncEngine), Box<dyn std::error::Error>> {
    if !oversized_schema {
        return super::super::write_tests::checkpoint_table(state, None);
    }
    let name = "x".repeat(CHECKPOINT_SCHEMA_THRESHOLD);
    let schema = ::test_utils::table_builder::partitioned_schema();
    let field = schema.field("part_long").unwrap().with_name(name.clone());
    let schema = schema.add([field])?.project(&["value", name.as_str()])?;
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().domain_metadata())
        .with_log_state(LogState::with_latest_version(0))
        .with_table_config(TableConfig::new().write_stats_as_struct(true))
        .with_schema(schema)
        .with_partition_columns([name])
        .with_data(1, 1)
        .build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    Ok((table, snapshot, engine))
}

fn file_bytes(engine: &dyn Engine, path: &Url) -> KernelResult<Bytes> {
    engine
        .storage_handler()
        .read_files(vec![(path.clone(), None)])?
        .next()
        .expect("expected one file read")
}

fn data_result(batches: Vec<RecordBatch>) -> PlanResult {
    PlanResult::Data(Box::new(batches.into_iter().map(|batch| {
        Ok(Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>)
    })))
}

#[rstest]
#[case::empty("empty", false)]
#[case::mixed("mixed", false)]
#[case::predecessor("predecessor", false)]
#[case::deletion_vector("deletion_vector", false)]
#[case::oversized_schema("empty", true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_plan_persists_statistics_and_reloads_without_older_commits(
    #[case] state: &str,
    #[case] oversized_schema: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a table with the requested checkpoint history and physical schema.
    let (table, mut snapshot, engine) = checkpoint_table(state, oversized_schema)?;
    if state == "deletion_vector" {
        ::test_utils::add_commit(
            table.table_root(),
            table.store().as_ref(),
            snapshot.version() + 1,
            crate::checkpoint::plan::tests::add("dv.parquet", Some(0)).to_string(),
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
    let expected_actions = match state {
        "empty" => 2,
        "deletion_vector" => 7,
        _ => 6,
    };
    let expected_adds = match state {
        "empty" => 0,
        "deletion_vector" => 2,
        _ => 1,
    };
    let executor = engine.require_plan_executor()?;
    // WHEN: one plan writes the checkpoint and its complete result becomes hint bytes.
    let result = executor.execute_op(Operation::QueryPlan(
        writer.declarative_checkpoint_plan(&engine)?,
    ))?;
    let bytes = writer.last_checkpoint_bytes_from_result(result)?;
    // THEN: the hint describes the stored file and its physical schema.
    let checkpoint_path = writer.checkpoint_path()?;
    let stored = storage
        .list_from(&log, None)?
        .find(|file| {
            file.as_ref()
                .is_ok_and(|file| file.location == checkpoint_path)
        })
        .expect("the completed descriptor must describe a stored file")?;
    let disk_schema = engine
        .parquet_handler()
        .read_parquet_footer(&stored)?
        .schema;
    let value: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(
        value,
        json!({
            "version": snapshot.version(),
            "size": expected_actions,
            "parts": null,
            "sizeInBytes": stored.size,
            "numOfAddFiles": expected_adds,
            "checkpointSchema": (!oversized_schema).then_some(&disk_schema),
            "tags": null,
            "v2Checkpoint": null,
            "checksum": null,
        }),
    );
    let hint: LastCheckpointHint = serde_json::from_slice(&bytes)?;
    assert!(hint.applies_to(&[ParsedLogPath::new(stored).unwrap()]));
    if let Some(previous) = previous_hint {
        assert_eq!(file_bytes(&engine, &hint_path)?, previous);
        assert!(
            executor
                .execute_op(Operation::IoOperation(IoOperation::write_bytes(
                    hint_path.clone(),
                    bytes.clone().into(),
                    false,
                )))
                .is_err()
        );
        assert_eq!(file_bytes(&engine, &hint_path)?, previous);
    } else {
        assert!(
            storage
                .list_from(&log, None)?
                .all(|file| file.unwrap().location != hint_path)
        );
    }
    // WHEN: the caller atomically publishes the completed hint.
    assert!(matches!(
        executor.execute_op(Operation::IoOperation(IoOperation::write_bytes(
            hint_path.clone(),
            bytes.clone().into(),
            true,
        )))?,
        PlanResult::Unit
    ));
    // THEN: readers observe the complete hint bytes.
    assert_eq!(file_bytes(&engine, &hint_path)?.as_ref(), bytes.as_slice());

    // WHEN: older history is removed, retaining the target commit for timestamp lookup.
    for file in storage.list_from(&log, None)? {
        let file = file?;
        if ParsedLogPath::new(file.clone()).is_some_and(|path| path.version < snapshot.version()) {
            storage.delete(&file.location)?;
        }
    }
    // THEN: a fresh snapshot loads the newly written checkpoint.
    let reloaded = Snapshot::builder_for(snapshot.table_root()).build(&engine)?;
    assert_eq!(reloaded.version(), snapshot.version());
    assert_eq!(
        reloaded.log_segment().checkpoint_version,
        Some(snapshot.version())
    );
    Ok(())
}

#[rstest]
#[case::negative_actions([-1, 0, 17], &["statistics", "root", "protocol", "metaData"], Some("Invalid checkpoint statistics"))]
#[case::negative_adds([1, -1, 17], &["statistics", "root", "protocol", "metaData"], Some("Invalid checkpoint statistics"))]
#[case::too_many_adds([1, 2, 17], &["statistics", "root", "protocol", "metaData"], Some("Invalid checkpoint statistics"))]
#[case::too_few_non_adds([2, 1, 17], &["statistics", "root", "protocol", "metaData"], Some("Invalid checkpoint statistics"))]
#[case::empty_boundary([2, 0, 17], &["statistics", "root", "protocol", "metaData"], None)]
#[case::negative_bytes([1, 0, -1], &["statistics", "root", "protocol", "metaData"], Some("Invalid checkpoint statistics"))]
#[case::short_bytes([2, 0, 16], &["statistics", "root", "protocol", "metaData"], Some("Checkpoint byte count does not match root file"))]
#[case::long_bytes([2, 0, 18], &["statistics", "root", "protocol", "metaData"], Some("Checkpoint byte count does not match root file"))]
#[case::late_error([2, 0, 17], &["statistics", "root", "late", "protocol", "metaData"], Some("late checkpoint result error"))]
fn checkpoint_statistics_decoder_validates_counts_and_root(
    #[case] counts: [i64; 3],
    #[case] arms: &[&str],
    #[case] expected_error: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a complete result whose counts or byte size may be inconsistent.
    let (_table, snapshot, engine) = checkpoint_table("empty", false)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let statistics =
        json!({"numActions": counts[0], "numOfAddFiles": counts[1], "sizeInBytes": counts[2]});
    let root = json!({"location": writer.checkpoint_path()?, "size": 17, "lastModified": 19,
        "checkpointSchema": serde_json::to_string(&schema! { nullable "value": LONG })?});
    let rows = arms
        .iter()
        .filter(|arm| **arm != "late")
        .map(|arm| {
            match *arm {
                "statistics" => json!({"statistics": statistics}),
                "root" => json!({"root": root}),
                "protocol" => json!({"protocol": writer.snapshot.table_configuration().protocol()}),
                "metaData" => json!({"metaData": writer.snapshot.table_configuration().metadata()}),
                _ => unreachable!(),
            }
            .to_string()
        })
        .collect::<Vec<_>>();
    let schema = writer.declarative_checkpoint_plan(&engine)?.schema;
    let batch = parse_json_impl(&StringArray::from(rows), schema)?;
    let batches = std::iter::once(Ok(
        Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>
    ))
    .chain(
        arms.contains(&"late")
            .then(|| Err(KernelError::generic("late checkpoint result error"))),
    );
    // WHEN: the writer validates the complete result before returning hint bytes.
    let bytes = writer.last_checkpoint_bytes_from_result(PlanResult::Data(Box::new(batches)));
    // THEN: integrity failures carry the Delta condition, while stream failures keep their type.
    if let Some(expected_error) = expected_error {
        let error = bytes.unwrap_err();
        assert!(error.to_string().contains(expected_error), "{error}");
        if arms.contains(&"late") {
            assert!(matches!(error, Error::Kernel(_)));
        } else {
            let Error::Delta(error) = error else {
                panic!("expected a Delta integrity error, got {error:?}");
            };
            assert_eq!(error.name(), "DELTA_TXN_LOG_FAILED_INTEGRITY");
            assert_eq!(error.sql_state(), Some("XXKDS"));
            assert_eq!(
                error.parameters()[0].value(),
                writer.snapshot.version().to_string()
            );
        }
    } else {
        let hint: LastCheckpointHint = serde_json::from_slice(&bytes?)?;
        assert_eq!(hint.size, counts[0]);
        assert_eq!(hint.num_of_add_files, Some(counts[1]));
        assert_eq!(hint.size_in_bytes, Some(counts[2]));
    }
    Ok(())
}

#[rstest]
#[case::wrong_version(
    "00000000000000000001.checkpoint.parquet",
    17,
    "Checkpoint root does not match this writer"
)]
#[case::wrong_directory(
    "other/00000000000000000000.checkpoint.parquet",
    17,
    "Checkpoint root does not match this writer"
)]
#[case::negative_size("00000000000000000000.checkpoint.parquet", -1, "Negative root size")]
#[case::malformed_name("not-a-log-file.parquet", 17, "Invalid checkpoint root file")]
#[case::commit_file(
    "00000000000000000000.json",
    17,
    "Checkpoint root does not match this writer"
)]
fn checkpoint_statistics_decoder_rejects_invalid_root(
    #[case] path: &str,
    #[case] size: i64,
    #[case] expected_error: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a result with a malformed or mismatched checkpoint descriptor.
    let (_table, snapshot, engine) = checkpoint_table("empty", false)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let rows = [
        json!({"statistics":{"numActions":2,"numOfAddFiles":0,"sizeInBytes":17}}),
        json!({"root":{"location":writer.snapshot.log_segment().log_root.join(path)?,"size":size,"lastModified":19,"checkpointSchema":serde_json::to_string(&schema! { nullable "value": LONG })?}}),
        json!({"protocol":writer.snapshot.table_configuration().protocol()}),
        json!({"metaData":writer.snapshot.table_configuration().metadata()}),
    ];
    let schema = writer.declarative_checkpoint_plan(&engine)?.schema;
    let batch = parse_json_impl(
        &StringArray::from(rows.map(|row| row.to_string()).to_vec()),
        schema,
    )?;
    // WHEN: the writer validates the descriptor before returning a hint.
    let error = writer
        .last_checkpoint_bytes_from_result(data_result(vec![batch]))
        .unwrap_err();
    // THEN: the failure identifies checkpoint integrity at this writer's version.
    assert!(error.to_string().contains(expected_error), "{error}");
    let Error::Delta(error) = error else {
        panic!("expected a Delta integrity error, got {error:?}");
    };
    assert_eq!(error.name(), "DELTA_TXN_LOG_FAILED_INTEGRITY");
    assert_eq!(
        error.parameters()[0].value(),
        writer.snapshot.version().to_string()
    );
    Ok(())
}

#[rstest]
#[case::below(CHECKPOINT_SCHEMA_THRESHOLD - 1, true)]
#[case::at(CHECKPOINT_SCHEMA_THRESHOLD, true)]
#[case::above(CHECKPOINT_SCHEMA_THRESHOLD + 1, false)]
fn checkpoint_schema_respects_length_limit(
    #[case] length: usize,
    #[case] included: bool,
    #[values("", "雪😀")] prefix: &str,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a physical schema with exactly the requested UTF-16 JSON length.
    let empty = schema_ref! { nullable "": STRING };
    let overhead = serde_json::to_string(&empty)?.encode_utf16().count();
    let name = format!(
        "{prefix}{}",
        "x".repeat(length - overhead - prefix.encode_utf16().count())
    );
    let schema = Arc::new(StructType::try_new([StructField::nullable(
        name,
        DataType::STRING,
    )])?);
    let (_table, snapshot, engine) = checkpoint_table("empty", false)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    // WHEN: the writer serializes the hint at this schema-size boundary.
    let bytes = writer.serialize_checkpoint_hint(
        &crate::checkpoint::LastCheckpointHintStats {
            num_actions: 2,
            num_of_add_files: 0,
            size_in_bytes: 17,
        },
        &FileMeta::new(writer.checkpoint_path()?, 19, 17),
        schema.clone(),
    )?;
    // THEN: schemas at the inclusive limit are retained, including non-ASCII field names.
    let hint: LastCheckpointHint = serde_json::from_slice(&bytes)?;
    assert_eq!(hint.checkpoint_schema, included.then_some(schema));
    Ok(())
}
