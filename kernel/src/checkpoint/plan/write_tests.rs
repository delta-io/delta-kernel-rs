use std::sync::Arc;

use ::test_utils::table_builder::{FeatureSet, LogState, TableConfig, TestTable, TestTableBuilder};
use bytes::Bytes;
use rstest::rstest;
use url::Url;

use super::CHECKPOINT_SCHEMA_THRESHOLD;
use crate::checkpoint::SelectedCheckpointType;
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::sync::SyncEngine;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::metrics::{
    CheckpointHintWriteOutcome, CheckpointSource, CheckpointWriteReportOutcome, MetricEvent,
};
use crate::path::ParsedLogPath;
use crate::schema::DataType;
use crate::transaction::UpdateTableOperation;
use crate::unit_test_utils::plans::{execute_plan as execute, json_rows};
use crate::unit_test_utils::{CapturingReporter, install_thread_local_metrics_reporter};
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

pub(super) fn checkpoint_write_events(reporter: &CapturingReporter) -> Vec<MetricEvent> {
    reporter
        .events()
        .into_iter()
        .filter(|event| {
            matches!(
                event,
                MetricEvent::DeclarativeCheckpointWriteCompleted(_)
                    | MetricEvent::DeclarativeCheckpointWriteFailed(_)
            )
        })
        .collect()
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

    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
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
    let events = checkpoint_write_events(&reporter);
    let [
        MetricEvent::DeclarativeCheckpointWriteCompleted(report),
        MetricEvent::DeclarativeCheckpointWriteFailed(retry),
    ] = events.as_slice()
    else {
        panic!("expected a successful write and failed retry: {events:?}")
    };
    assert_eq!(report.version, snapshot.version());
    assert_eq!(report.checkpoint_type, SelectedCheckpointType::V1);
    assert_eq!(report.outcome, CheckpointWriteReportOutcome::Success);
    assert_eq!(report.num_actions, expected.len().try_into().ok());
    assert_eq!(report.num_add_files, expected_adds.try_into().ok());
    assert_eq!(report.size_in_bytes, Some(stored.size));
    assert_eq!(report.hint_outcome, CheckpointHintWriteOutcome::Written);
    assert_eq!(
        report.hint_serialized_size_bytes,
        bytes.len().try_into().ok()
    );
    assert_eq!(
        report.ctx.table_id.as_deref(),
        Some(snapshot.table_configuration().metadata().id())
    );
    assert_eq!(
        report.ctx.table_path.as_deref(),
        Some(snapshot.table_root().as_str())
    );
    assert!(report.ctx.correlation_id.is_none());
    assert!(
        [
            report.planning_duration_ns,
            report.execution_duration_ns,
            report.validation_duration_ns,
            report.hint_duration_ns,
        ]
        .into_iter()
        .all(|duration| duration.is_some())
    );
    assert!(report.num_plan_nodes > 0);
    assert!(report.total_json_bytes.is_some());
    assert!(report.total_parquet_bytes.is_some());
    assert!(report.commit_total_size_bytes.is_some());
    assert_eq!(report.checkpoint.is_some(), state == "predecessor");
    if let Some(checkpoint) = &report.checkpoint {
        assert_eq!(checkpoint.source, Some(CheckpointSource::SnapshotCache));
        assert!(checkpoint.info.is_some());
        assert_eq!(
            checkpoint.root_footer_calls
                + checkpoint.sidecar_footer_calls
                + checkpoint.metadata_query_calls,
            0
        );
    }
    assert_ne!(retry.ctx.operation_id, report.ctx.operation_id);
    assert_eq!(retry.outcome, CheckpointWriteReportOutcome::ExecutionError);
    assert!(retry.execution_duration_ns.is_some());
    assert!(retry.validation_duration_ns.is_none());
    assert_eq!(
        (retry.num_actions, retry.num_add_files, retry.size_in_bytes),
        (None, None, None)
    );
    assert_eq!(retry.hint_outcome, CheckpointHintWriteOutcome::NotAttempted);
    assert!(retry.hint_duration_ns.is_none());
    assert!(retry.hint_serialized_size_bytes.is_none());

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

struct FailHintWrite {
    inner: Arc<dyn PlanExecutor>,
}

impl PlanExecutor for FailHintWrite {
    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        if matches!(&op, Operation::IoOperation(IoOperation::WriteBytes { .. })) {
            return Err(KernelError::generic("hint publication failure"));
        }
        self.inner.execute_op(op)
    }
}

#[rstest]
#[case::no_hint("mixed")]
#[case::existing_hint("predecessor")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_hint_publication_failure_leaves_hint_unchanged(
    #[case] state: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a checkpoint executor that fails the first hint write, after writing the data.
    let (_table, snapshot, inner) = checkpoint_table(state, None)?;
    let hint_path = LastCheckpointHint::path(&snapshot.log_segment().log_root)?;
    let previous = (state == "predecessor")
        .then(|| file_bytes(&inner, &hint_path))
        .transpose()?;
    let executor = Arc::new(FailHintWrite {
        inner: inner.require_plan_executor()?,
    });
    let engine = DelegatingEngine::new(Arc::new(inner)).with_plan_executor(executor);
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    // WHEN: hint publication fails after the checkpoint data has completed.
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    ::test_utils::assert_result_error_with_message(
        writer.write_declarative_checkpoint(&engine),
        "hint publication failure",
    );
    let path = writer.checkpoint_path()?;
    let data = file_bytes(&engine, &path)?;
    let error = writer.write_declarative_checkpoint(&engine).unwrap_err();
    assert!(matches!(error, Error::Kernel(error)
        if matches!(error.without_backtrace(), KernelError::FileAlreadyExists(_))));
    assert_eq!(file_bytes(&engine, &path)?, data);
    let events = checkpoint_write_events(&reporter);
    let [
        MetricEvent::DeclarativeCheckpointWriteFailed(report),
        MetricEvent::DeclarativeCheckpointWriteFailed(retry),
    ] = events.as_slice()
    else {
        panic!("expected hint failure followed by an existing-file failure: {events:?}")
    };
    assert_eq!(report.checkpoint_type, SelectedCheckpointType::V1);
    assert_eq!(report.outcome, CheckpointWriteReportOutcome::HintError);
    assert!(report.num_actions.is_some());
    assert!(report.num_add_files.is_some());
    assert_eq!(report.size_in_bytes, data.len().try_into().ok());
    assert_eq!(report.hint_outcome, CheckpointHintWriteOutcome::Error);
    assert!(report.hint_duration_ns.is_some());
    assert!(
        report
            .hint_serialized_size_bytes
            .is_some_and(|bytes| bytes > 0)
    );
    assert_eq!(retry.outcome, CheckpointWriteReportOutcome::ExecutionError);
    assert_eq!(
        (retry.num_actions, retry.num_add_files, retry.size_in_bytes),
        (None, None, None)
    );
    // THEN: the old hint is unchanged, or no hint was created.
    if let Some(previous) = previous {
        assert_eq!(file_bytes(&engine, &hint_path)?, previous);
    } else {
        assert!(engine.storage_handler().head(&hint_path).is_err());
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
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    // WHEN: data planning rejects V2 without I/O.
    ::test_utils::assert_result_error_with_message(
        writer.declarative_checkpoint_data_plan(&no_executor),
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
    let events = checkpoint_write_events(&reporter);
    let [
        MetricEvent::DeclarativeCheckpointWriteFailed(executor),
        MetricEvent::DeclarativeCheckpointWriteFailed(planning),
    ] = events.as_slice()
    else {
        panic!("expected two failed write reports: {events:?}")
    };
    assert_eq!(
        executor.outcome,
        CheckpointWriteReportOutcome::PlanningError
    );
    assert!(executor.planning_duration_ns.is_none());
    assert_eq!(
        planning.outcome,
        CheckpointWriteReportOutcome::PlanningError
    );
    assert!(planning.planning_duration_ns.is_some());
    for report in [executor, planning] {
        assert_eq!(report.checkpoint_type, SelectedCheckpointType::V2);
        assert!(report.total_json_bytes.is_none());
        assert!(report.total_parquet_bytes.is_none());
        assert!(report.commit_total_size_bytes.is_none());
        assert!(report.execution_duration_ns.is_none());
        assert!(report.validation_duration_ns.is_none());
        assert_eq!(
            (
                report.num_actions,
                report.num_add_files,
                report.size_in_bytes
            ),
            (None, None, None)
        );
        assert_eq!(
            report.hint_outcome,
            CheckpointHintWriteOutcome::NotAttempted
        );
    }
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
async fn checkpoint_report_retains_failed_input_checkpoint_lookup()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a snapshot whose previously selected checkpoint disappears before write planning.
    let (table, snapshot, engine) = checkpoint_table("predecessor", None)?;
    let hint_path = LastCheckpointHint::path(&snapshot.log_segment().log_root)?;
    engine.storage_handler().delete(&hint_path)?;
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let input = snapshot
        .log_segment()
        .listed
        .checkpoint_parts
        .first()
        .unwrap();
    engine.storage_handler().delete(&input.location.location)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    // WHEN: discovery cannot resolve the missing input checkpoint.
    assert!(writer.write_declarative_checkpoint(&engine).is_err());
    // THEN: lookup metrics survive without constructing a planner or attempting execution.
    let events = checkpoint_write_events(&reporter);
    let [MetricEvent::DeclarativeCheckpointWriteFailed(report)] = events.as_slice() else {
        panic!("expected one failed write report: {events:?}")
    };
    assert_eq!(report.outcome, CheckpointWriteReportOutcome::PlanningError);
    assert!(report.planning_duration_ns.is_some());
    assert!(report.execution_duration_ns.is_none());
    assert!(report.total_json_bytes.is_none());
    assert!(report.total_parquet_bytes.is_none());
    assert!(report.commit_total_size_bytes.is_none());
    let checkpoint = report.checkpoint.as_ref().unwrap();
    assert_eq!(checkpoint.version, 1);
    assert!(checkpoint.root_footer_calls + checkpoint.metadata_query_calls > 0);
    assert!(checkpoint.info.is_none());
    assert_eq!(
        (
            report.num_actions,
            report.num_add_files,
            report.size_in_bytes
        ),
        (None, None, None)
    );
    Ok(())
}
