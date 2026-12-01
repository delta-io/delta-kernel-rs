//! Executes checkpoint specs on isolated copies and checks the persisted table state.

use std::path::Path;
use std::sync::Arc;

use delta_kernel::actions::SetTransaction;
use delta_kernel::arrow::array::RecordBatch;
use delta_kernel::arrow::compute::concat_batches;
use delta_kernel::arrow::datatypes::Schema as ArrowSchema;
#[cfg(not(feature = "declarative-plans"))]
use delta_kernel::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use delta_kernel::engine::arrow_conversion::TryFromKernel as _;
use delta_kernel::engine::arrow_data::EngineDataArrowExt as _;
use delta_kernel::snapshot::CheckpointWriteResult;
#[cfg(not(feature = "declarative-plans"))]
use delta_kernel::table_features::TableFeature;
use delta_kernel::{Engine, KernelResult, Snapshot, Version};
#[cfg(feature = "declarative-plans")]
use delta_kernel::{
    engine::arrow_conversion::TryFromArrow as _,
    engine::arrow_data::ArrowEngineData,
    engine::{plans::PlanBasedEngine, sync::plan::SyncPlanExecutor},
    expressions::{ColumnName, lit, null_lit},
    schema::StructType,
    struct_patch::ProjectionStructPatchBuilder,
};
use delta_kernel_workloads::models::{ReadExpected, SnapshotExpected, Spec, TimeTravel};
use test_utils::copy_directory;
use url::Url;

use super::workload::{execute_and_validate_workload, execute_read_workload};
use super::{LoadedTestCase, TestCase};
use crate::data::assert_data_matches;

pub(super) fn execute_checkpoint_workload(
    source_engine: Arc<dyn Engine>,
    table_root: &Url,
    version: Version,
    expected_dir: &Path,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let source = table_root
        .to_file_path()
        .map_err(|_| "Checkpoint specs require a local table")?;
    let temp = tempfile::tempdir()?;
    copy_directory(&source, temp.path())?;
    let written_root =
        Url::from_directory_path(temp.path()).map_err(|_| "Invalid temporary path")?;
    let log = temp.path().join("_delta_log");
    // Remove fixture checkpoints and CRCs so the operation must reconstruct and write new state.
    for entry in std::fs::read_dir(&log)? {
        let path = entry?.path();
        let name = path.file_name().unwrap().to_string_lossy();
        if name == "_last_checkpoint" || name.contains(".checkpoint.") || name.ends_with(".crc") {
            std::fs::remove_file(path)?;
        }
    }
    // Checkpoint writes pull their input while writing; use a runtime with multiple workers.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let _guard = runtime.enter();
    let engine: Arc<dyn Engine> = test_utils::create_default_engine_mt_executor(&written_root)?;
    let snapshot = Snapshot::builder_for(&written_root)
        .at_version(version)
        .build(engine.as_ref())?;
    let expected = checkpoint_actions(&snapshot, engine.as_ref())?;
    #[cfg(feature = "declarative-plans")]
    let expected = {
        // Compare Runtime's checkpoint payload rules with the unchanged imperative reference.
        let input = Arc::new(StructType::try_from_arrow(expected.schema())?);
        let mut patch = ProjectionStructPatchBuilder::new(&input)
            .replace_expr_at(["add"], "dataChange", lit(false))
            .replace_expr_at(["remove"], "dataChange", lit(false));
        for name in ["stats", "tags"] {
            let field = input.field_at(&ColumnName::new(["remove", name]))?;
            patch = patch.replace_expr_at(["remove"], name, null_lit(field.data_type().clone()));
        }
        let (output, expression) = patch.build()?;
        engine
            .evaluation_handler()
            .new_expression_evaluator(input, expression, output.into())?
            .evaluate(&ArrowEngineData::new(expected))?
            .try_into_record_batch()?
    };

    write_checkpoint(snapshot, engine.clone(), &log)?;

    // Keep the target commit for timestamp lookup; older JSON cannot mask a broken checkpoint.
    for entry in std::fs::read_dir(&log)? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "json")
            && path
                .file_stem()
                .and_then(|name| name.to_str())
                .and_then(|name| name.parse::<Version>().ok())
                .is_some_and(|commit| commit < version)
        {
            std::fs::remove_file(path)?;
        }
    }
    let reloaded = Snapshot::builder_for(&written_root)
        .at_version(version)
        .build(engine.as_ref())?;
    assert_eq!(reloaded.log_segment().checkpoint_version, Some(version));
    let actual = checkpoint_actions(&reloaded, engine.as_ref())?;
    assert_data_matches(vec![actual], &expected.schema(), expected)?;

    let case = expected_dir
        .parent()
        .and_then(Path::parent)
        .ok_or("Invalid checkpoint expected directory")?;
    for entry in std::fs::read_dir(case.join("specs"))? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "json")
            && let LoadedTestCase::Supported(test) = TestCase::load(&path)?
        {
            let time_travel = match &test.spec {
                Spec::Read(spec) => spec.time_travel.as_ref(),
                Spec::SnapshotConstruction(spec) => spec.time_travel.as_ref(),
                Spec::Checkpoint { .. } => continue,
            };
            let companion_version = time_travel.map(TimeTravel::as_version).transpose();
            // Standalone specs cover older versions whose history cleanup removed.
            if matches!(companion_version, Ok(Some(target)) if target < version) {
                continue;
            }
            match &test.spec {
                Spec::Read(spec) => {
                    if matches!(spec.expected.as_ref(), Some(ReadExpected::Error { .. })) {
                        execute_and_validate_workload(
                            engine.clone(),
                            &written_root,
                            &test.spec,
                            &test.expected_dir(),
                        )?;
                        continue;
                    }
                    // Compare successful reads directly; golden data may have timestamp precision
                    // divergences already covered by the standalone read specs.
                    let expected = execute_read_workload(source_engine.clone(), table_root, spec)?;
                    let schema = Arc::new(ArrowSchema::try_from_kernel(expected.schema.as_ref())?);
                    let expected = concat_batches(&schema, &expected.batches)?;
                    let actual = execute_read_workload(engine.clone(), &written_root, spec)?;
                    assert_data_matches(actual.batches, &schema, expected)?;
                }
                Spec::SnapshotConstruction(snapshot_spec) => {
                    execute_and_validate_workload(
                        engine.clone(),
                        &written_root,
                        &test.spec,
                        &test.expected_dir(),
                    )?;
                    if matches!(
                        snapshot_spec.expected.as_ref(),
                        Some(SnapshotExpected::Error { .. })
                    ) {
                        continue;
                    }
                    let mut builder = Snapshot::builder_for(&written_root);
                    if let Some(target) = companion_version? {
                        builder = builder.at_version(target);
                    }
                    let companion = builder.build(engine.as_ref())?;
                    let spec: serde_json::Value =
                        serde_json::from_reader(std::fs::File::open(path)?)?;
                    let expected = &spec["expected"];
                    for txn in expected["setTransactions"].as_array().into_iter().flatten() {
                        let txn: SetTransaction = serde_json::from_value(txn.clone())?;
                        assert_eq!(
                            companion
                                .reader()
                                .get_app_id_version(txn.app_id(), engine.as_ref())?,
                            Some(txn.version())
                        );
                    }
                    for domain in expected["domainMetadata"].as_array().into_iter().flatten() {
                        assert_eq!(
                            companion.reader().get_domain_metadata(
                                domain["domain"].as_str().ok_or("Missing domain")?,
                                engine.as_ref(),
                            )?,
                            domain["configuration"].as_str().map(str::to_owned)
                        );
                    }
                }
                Spec::Checkpoint { .. } => {}
            }
        }
    }
    Ok(())
}

fn write_checkpoint(
    snapshot: Arc<Snapshot>,
    engine: Arc<dyn Engine>,
    log: &Path,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    #[cfg(feature = "declarative-plans")]
    {
        let executor = Arc::new(SyncPlanExecutor::new(None));
        let planning_engine = PlanBasedEngine::new(Some(engine), executor);
        let (result, checkpointed) = snapshot.checkpoint(&planning_engine, None)?;
        assert_eq!(result, CheckpointWriteResult::Written);
        assert_eq!(
            checkpointed.log_segment().checkpoint_version,
            Some(snapshot.version())
        );
        assert!(log.join("_last_checkpoint").is_file());
        Ok(())
    }
    #[cfg(not(feature = "declarative-plans"))]
    {
        let v2 = snapshot
            .table_configuration()
            .is_feature_supported(&TableFeature::V2Checkpoint);
        let spec = v2.then_some(CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
            file_actions_per_sidecar_hint: Some(1),
        }));
        assert_eq!(
            snapshot.checkpoint(engine.as_ref(), spec.as_ref())?.0,
            CheckpointWriteResult::Written
        );
        assert!(log.join("_last_checkpoint").is_file());
        Ok(())
    }
}

fn checkpoint_actions(
    snapshot: &Arc<Snapshot>,
    engine: &dyn Engine,
) -> KernelResult<RecordBatch, Box<dyn std::error::Error>> {
    let batches = snapshot
        .clone()
        .create_checkpoint_writer(engine)?
        .checkpoint_data(engine)?
        .map(|batch| batch?.apply_selection_vector()?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    Ok(concat_batches(&batches[0].schema(), &batches)?)
}

#[cfg(test)]
mod tests {
    use delta_kernel::committer::FileSystemCommitter;
    use delta_kernel::schema::schema_ref;
    use delta_kernel::transaction::UpdateTableOperation;
    use delta_kernel::transaction::create_table::create_table;
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;

    #[test_case("expected_read_error", None; "validates_expected_read_error")]
    #[test_case("removed_history", Some(0); "skips_companions_before_checkpoint")]
    #[test_case("snapshot_state", Some(2); "checks_explicit_later_state")]
    #[test_case("snapshot_state", None; "checks_latest_state")]
    #[test_case("snapshot_state", Some(1); "checks_checkpoint_version_state")]
    #[test_case("expected_snapshot_error", None; "keeps_expected_snapshot_error_valid")]
    fn checkpoint_companions_respect_expected_results_and_versions(
        scenario: &str,
        companion_version: Option<u64>,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        let case = tempfile::tempdir()?;
        let table_path = case.path().join("delta");
        std::fs::create_dir(&table_path)?;
        let table_root = Url::from_directory_path(&table_path).unwrap();
        let source_engine = test_utils::create_default_engine(&table_root)?;
        let mut snapshot = create_table(
            &table_root,
            schema_ref! { nullable "id": INTEGER },
            "acceptance-test",
            true,
        )
        .with_table_properties([("delta.feature.domainMetadata", "supported")])
        .with_transaction_id("job", 0)
        .with_domain_metadata("app.config", "v0")
        .build(source_engine.as_ref(), Box::new(FileSystemCommitter::new()))?
        .commit(source_engine.as_ref())?
        .unwrap_post_commit_snapshot();
        for version in 1..=2 {
            snapshot = snapshot
                .update_table(UpdateTableOperation::Write, "acceptance-test", true)
                .with_transaction_id("job", version)
                .with_domain_metadata("app.config", format!("v{version}"))
                .build(source_engine.as_ref(), Box::new(FileSystemCommitter::new()))?
                .commit(source_engine.as_ref())?
                .unwrap_post_commit_snapshot();
        }
        assert_eq!(snapshot.version(), 2);

        let specs = case.path().join("specs");
        std::fs::create_dir(&specs)?;
        std::fs::write(
            specs.join("successful_read.json"),
            json!({"type": "read", "expected": {"rowCount": 0}}).to_string(),
        )?;
        let mut companion = match scenario {
            "expected_read_error" => json!({
                "type": "read",
                "version": -1,
                "error": {"errorCode": "DELTA_TABLE_RESTORE_VERSION_INVALID"}
            }),
            "expected_snapshot_error" => json!({
                "type": "snapshotConstruction",
                "version": -1,
                "error": {"errorCode": "DELTA_TABLE_RESTORE_VERSION_INVALID"}
            }),
            "removed_history" => {
                std::fs::write(
                    specs.join("historical_read.json"),
                    json!({"type": "read", "version": 0, "expected": {"rowCount": 0}}).to_string(),
                )?;
                json!({
                    "type": "snapshotConstruction",
                    "expected": {
                        "protocol": snapshot.table_configuration().protocol(),
                        "metadata": snapshot.table_configuration().metadata()
                    }
                })
            }
            "snapshot_state" => {
                let expected_version = companion_version.unwrap_or(2);
                json!({
                    "type": "snapshotConstruction",
                    "expected": {
                        "protocol": snapshot.table_configuration().protocol(),
                        "metadata": snapshot.table_configuration().metadata(),
                        "setTransactions": [{"appId": "job", "version": expected_version}],
                        "domainMetadata": [{
                            "domain": "app.config",
                            "configuration": format!("v{expected_version}")
                        }]
                    }
                })
            }
            _ => unreachable!(),
        };
        if let Some(version) = companion_version {
            companion["version"] = Value::from(version);
        }
        std::fs::write(specs.join("companion.json"), companion.to_string())?;
        execute_checkpoint_workload(
            source_engine,
            &table_root,
            1,
            &case.path().join("expected/checkpoint"),
        )?;
        assert!(
            table_path
                .join("_delta_log/00000000000000000000.json")
                .is_file()
        );
        assert!(
            !table_path
                .join("_delta_log/00000000000000000001.checkpoint.parquet")
                .exists()
        );
        Ok(())
    }
}
