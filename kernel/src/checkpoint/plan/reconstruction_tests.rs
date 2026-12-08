use std::sync::{Arc, Mutex};

use ::test_utils::table_builder::{FeatureSet, LogState, TableConfig, TestTableBuilder};
use ::test_utils::{add_commit, record_batch_to_bytes};
use itertools::Itertools as _;
use rstest::rstest;
use serde_json::{Value, json};

use super::tests::add;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{CheckpointDiscovery, VERSION};
use crate::arrow::array::StringArray;
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::last_checkpoint_hint::{HintAction, LastCheckpointHint, LastCheckpointV2};
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::path::Path;
use crate::path::LogPathFileType;
use crate::plans::{Operation, Plan, PlanExecutor, PlanResult};
use crate::schema::schema_ref;
use crate::unit_test_utils::load_test_table;
use crate::unit_test_utils::plans::{execute_plan as execute, json_rows};
use crate::{Engine, KernelResult, Snapshot, SnapshotRef};

fn reconstruction_plan(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    actions: ActionSet,
) -> crate::Result<Plan> {
    let writer = snapshot.clone().create_checkpoint_writer(engine)?;
    let source = if actions.contains_content_actions() {
        CheckpointDiscovery::resolve(snapshot.log_segment(), engine)?
    } else {
        None
    };
    Ok(writer
        .metadata_planner(actions)?
        .with_checkpoint_source(source)
        .replay()?
        .project_patch(|patch| {
            if actions == ActionSet::ALL {
                super::checkpoint_file_projection(patch)
            } else {
                patch.drop(VERSION)
            }
        })?
        .build()?)
}

struct TrailingMetadataErrorExecutor(SyncPlanExecutor);

impl PlanExecutor for TrailingMetadataErrorExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        let batches = self.0.execute_op(operation)?.into_data()?;
        Ok(PlanResult::Data(Box::new(batches.chain(std::iter::once(
            Err(crate::KernelError::generic(
                "late preparation metadata error",
            )),
        )))))
    }
}

struct DiscoveryObserver {
    inner: SyncPlanExecutor,
    exchange: Arc<Mutex<(usize, usize, usize)>>,
}

impl PlanExecutor for DiscoveryObserver {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match self.inner.execute_op(operation)? {
            PlanResult::Data(batches) => {
                let exchange = self.exchange.clone();
                Ok(PlanResult::Data(Box::new(batches.map(move |batch| {
                    let batch = batch?.try_into_record_batch()?;
                    let rows = json_rows(std::slice::from_ref(&batch), false)?;
                    fn payload_values(value: &Value) -> usize {
                        1 + match value {
                            Value::Array(values) => values.iter().map(payload_values).sum(),
                            Value::Object(values) => values.values().map(payload_values).sum(),
                            _ => 0,
                        }
                    }
                    let mut counts = exchange.lock().unwrap();
                    counts.0 += batch.num_rows();
                    counts.1 += rows.iter().map(payload_values).sum::<usize>();
                    Ok(Box::new(ArrowEngineData::new(batch)) as _)
                }))))
            }
            result => {
                if matches!(result, PlanResult::ParquetFooter(_)) {
                    self.exchange.lock().unwrap().2 += 1;
                }
                Ok(result)
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reconstruction_keeps_predecessor_descriptors_in_engine()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: real persisted sidecars beyond the hint cap, with a fixed one-commit tail.
    let mut observations = Vec::new();
    for sidecar_count in [3, 37] {
        let table = TestTableBuilder::new()
            .with_features(FeatureSet::new().v2_checkpoint())
            .with_table_config(TableConfig::new().write_stats_as_struct(false))
            .with_data(0, 0)
            .build()?;
        let setup = SyncEngine::new_with_store(table.store().clone());
        let initial = Snapshot::builder_for(table.table_root()).build(&setup)?;
        let schema = schema_ref! { (&crate::actions::ADD_FIELD), (&crate::actions::REMOVE_FIELD) };
        let mut root = vec![
            json!({"protocol": initial.table_configuration().protocol()}),
            json!({"metaData": initial.table_configuration().metadata()}),
            json!({"checkpointMetadata": {"version": 0, "tags": {
                "sidecarFileSchema": serde_json::to_string(&schema)?,
            }}}),
        ];
        for i in 0..sidecar_count {
            let batch = parse_json_impl(
                &StringArray::from(vec![add(&format!("file-{i}.parquet"), None).to_string()]),
                schema.clone(),
            )?;
            let bytes = record_batch_to_bytes(&batch);
            let name = format!("sidecar-{i}.parquet");
            root.push(json!({"sidecar": {"path": name, "sizeInBytes": bytes.len(),
                "modificationTime": 1}}));
            table
                .store()
                .put(
                    &Path::from(format!("_delta_log/_sidecars/{name}")),
                    bytes.into(),
                )
                .await?;
        }
        let root_path = Path::from(
            "_delta_log/00000000000000000000.checkpoint.00000000-0000-0000-0000-000000000001.json",
        );
        table
            .store()
            .put(&root_path, root.iter().join("\n").into())
            .await?;
        add_commit(
            table.table_root(),
            table.store().as_ref(),
            1,
            [
                json!({"remove":{"path":"file-0.parquet","deletionTimestamp":0,"dataChange":true}}),
                add("tail.parquet", None),
            ]
            .iter()
            .join("\n"),
        )
        .await?;
        let loaded = Snapshot::builder_for(table.table_root()).build(&setup)?;
        assert_eq!(loaded.log_segment().checkpoint_version, Some(0));
        let snapshot = Arc::new(Snapshot::new(
            loaded.log_segment().clone(),
            loaded.table_configuration().clone(),
        )?);
        let exchange = Arc::new(Mutex::new((0, 0, 0)));
        let engine = DelegatingEngine::new(Arc::new(CountingEngine::new_no_io(Arc::new(
            SyncEngine::new(),
        ))))
        .with_plan_executor(Arc::new(DiscoveryObserver {
            inner: SyncPlanExecutor::new(Some(table.store().clone())),
            exchange: exchange.clone(),
        }));

        // WHEN: the shared planner reconstructs file actions and non-content metadata separately.
        let content = reconstruction_plan(&snapshot, &engine, ActionSet::live_adds())?;
        let non_content = reconstruction_plan(
            &snapshot,
            &engine,
            ActionSet {
                live_adds: false,
                include_tombstones: false,
                ..ActionSet::ALL
            },
        )?;
        assert!(snapshot.cached_checkpoint_info().is_none());
        observations.push(*exchange.lock().unwrap());
        assert!(
            observations.last().unwrap().0 <= 1,
            "discovery returned complete descriptor rows: {observations:?}"
        );

        // THEN: terminal assertions may collect; expired removes suppress older adds completely.
        let content_rows = json_rows(&execute(&engine, content)?, false)?;
        assert_eq!(content_rows.len(), sidecar_count);
        assert!(
            content_rows
                .iter()
                .all(|row| row["add"]["path"] != "file-0.parquet")
        );
        assert!(
            content_rows
                .iter()
                .any(|row| row["add"]["path"] == "tail.parquet")
        );
        assert_eq!(json_rows(&execute(&engine, non_content)?, false)?.len(), 2);
        // WHEN: sidecar contents are unavailable, non-file replay still reads only root and tail.
        for i in 0..sidecar_count {
            table
                .store()
                .delete(&Path::from(format!(
                    "_delta_log/_sidecars/sidecar-{i}.parquet"
                )))
                .await?;
        }
        // THEN: non-content replay can also be planned after the sidecars have disappeared.
        let before = *exchange.lock().unwrap();
        let non_content = reconstruction_plan(
            &snapshot,
            &engine,
            ActionSet {
                live_adds: false,
                include_tombstones: false,
                ..ActionSet::ALL
            },
        )?;
        assert_eq!(*exchange.lock().unwrap(), before);
        assert_eq!(json_rows(&execute(&engine, non_content)?, false)?.len(), 2);
    }
    assert_eq!(
        observations[0], observations[1],
        "metadata must stay bounded as sidecars grow"
    );
    Ok(())
}

#[rstest]
#[case::json_sidecars("v2-checkpoints-json-with-sidecars", false)]
#[case::parquet_sidecars("v2-checkpoints-parquet-with-sidecars", false)]
#[case::json_inline("v2-checkpoints-json-without-sidecars", false)]
#[case::parquet_inline("v2-checkpoints-parquet-without-sidecars", false)]
#[case::structured_sidecars("v2-parquet-sidecars-struct-stats-only", true)]
#[case::classic_structured_inline("v2-classic-parquet-struct-stats-only", false)]
#[case::multipart("v1-multi-part-struct-stats-only", false)]
#[case::multipart_partitioned("v1-multi-part-partitioned-struct-stats-only", false)]
fn checkpoint_reconstruction_handles_prefetch_and_schema_discovery(
    #[case] table: &str,
    #[case] root_has_schema_tag: bool,
    #[values(
        "complete",
        "omitted",
        "missing_schema",
        "invalid_schema",
        "stale_classic_schema",
        "absent",
        "stale",
        "mismatch"
    )]
    hint_state: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: persisted inline/manifest checkpoints and independent legacy reconstruction results.
    let (setup, loaded, _tempdir) = load_test_table(table)?;
    let expected_writer = loaded.clone().create_checkpoint_writer(setup.as_ref())?;
    let expected = expected_writer
        .checkpoint_data(setup.as_ref())?
        .map(|batch| batch?.apply_selection_vector()?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    let info = loaded.checkpoint_info(setup.as_ref())?.unwrap();
    let root = &loaded.log_segment().listed.checkpoint_parts[0];
    let root_schema = if root.is_json() {
        None
    } else {
        Some(
            setup
                .require_plan_executor()?
                .read_parquet_footer(root.location.clone())?
                .schema,
        )
    };
    let metadata = crate::actions::CheckpointMetadata::new(
        root.version_as_i64()?,
        Some(
            [(
                crate::actions::SIDECAR_FILE_SCHEMA_TAG.to_owned(),
                serde_json::to_string(info.leaf_schema())?,
            )]
            .into(),
        ),
    );
    let mut hint = LastCheckpointHint {
        version: root.version,
        checkpoint_schema: root_schema.clone(),
        parts: matches!(root.file_type, LogPathFileType::MultiPartCheckpoint { .. })
            .then_some(loaded.log_segment().listed.checkpoint_parts.len()),
        v2_checkpoint: (root.file_type == LogPathFileType::UuidCheckpoint).then(|| {
            LastCheckpointV2 {
                path: root.filename.clone(),
                sidecar_files: Some(
                    info.sidecars
                        .iter()
                        .map(|file| {
                            crate::actions::Sidecar::new(
                                file.location.to_string(),
                                file.size.try_into().unwrap(),
                                file.last_modified,
                                None,
                            )
                        })
                        .collect(),
                ),
                non_file_actions: Some(vec![HintAction::CheckpointMetadata(metadata)]),
                ..Default::default()
            }
        }),
        ..Default::default()
    };
    assert!(hint.applies_to(&loaded.log_segment().listed.checkpoint_parts));
    match hint_state {
        "omitted" => {
            if let Some(v2) = &mut hint.v2_checkpoint {
                v2.sidecar_files = None;
                v2.non_file_actions = None;
            }
            hint.checkpoint_schema = None;
        }
        "missing_schema" | "invalid_schema" => {
            hint.checkpoint_schema = None;
            if let Some(v2) = &mut hint.v2_checkpoint {
                let Some(HintAction::CheckpointMetadata(metadata)) =
                    v2.non_file_actions.as_mut().unwrap().first_mut()
                else {
                    unreachable!()
                };
                metadata.tags = (hint_state == "invalid_schema").then(|| {
                    [(
                        crate::actions::SIDECAR_FILE_SCHEMA_TAG.to_owned(),
                        "not a schema".to_owned(),
                    )]
                    .into()
                });
            }
        }
        "stale_classic_schema" if root.file_type == LogPathFileType::ClassicCheckpoint => {
            hint.checkpoint_schema = Some(crate::checkpoint::CHECKPOINT_ACTIONS_SCHEMA_V1.clone());
        }
        "stale" => hint.version = hint.version.checked_sub(1).unwrap(),
        "mismatch" => {
            if let Some(v2) = &mut hint.v2_checkpoint {
                v2.path = format!(
                    "{:020}.checkpoint.00000000-0000-0000-0000-000000000099.json",
                    root.version
                );
            } else {
                hint.parts = Some(hint.parts.unwrap_or(1) + 1);
            }
        }
        _ => {}
    }
    let mut segment = loaded.log_segment().clone();
    segment.last_checkpoint_metadata = (hint_state != "absent").then_some(hint);
    let snapshot = Arc::new(Snapshot::new(
        segment,
        loaded.table_configuration().clone(),
    )?);
    let exchange = Arc::new(Mutex::new((0, 0, 0)));
    let engine = DelegatingEngine::new(Arc::new(CountingEngine::new_no_io(Arc::new(
        SyncEngine::new(),
    ))))
    .with_plan_executor(Arc::new(DiscoveryObserver {
        inner: SyncPlanExecutor::default(),
        exchange: exchange.clone(),
    }));

    // WHEN: reconstruction uses only the declarative executor, including footer probes.
    let combined = reconstruction_plan(&snapshot, &engine, ActionSet::ALL)?;
    let (rows, _, footers) = *exchange.lock().unwrap();

    // THEN: V1 schemas and applicable sidecar prefetch skip the summary; footer reads are reused.
    let segment = snapshot.log_segment();
    let prefetched = segment.checkpoint_hint_sidecars().is_some();
    let has_discovery_columns = root_schema.as_ref().is_none_or(|schema| {
        schema.contains(crate::actions::SIDECAR_NAME)
            || schema.contains(crate::actions::CHECKPOINT_METADATA_NAME)
    });
    assert_eq!(rows, usize::from(!prefetched && has_discovery_columns));
    let root_footer = !root.is_json()
        && root.file_type != LogPathFileType::UuidCheckpoint
        && !prefetched
        && (root.file_type == LogPathFileType::ClassicCheckpoint
            || segment.checkpoint_hint_schema().is_none());
    let schema_available = if info.sidecars.is_empty() {
        root.is_json() || segment.checkpoint_hint_schema().is_some() || root_footer
    } else if prefetched {
        segment.checkpoint_hint_sidecar_file_schema().is_some()
    } else {
        root_has_schema_tag
    };
    assert_eq!(
        footers,
        usize::from(root_footer) + usize::from(!schema_available)
    );
    assert!(snapshot.cached_checkpoint_info().is_none());
    let combined = json_rows(&execute(&engine, combined)?, false)?;
    fn normalize(rows: Vec<Value>) -> Vec<Value> {
        let mut rows = rows;
        rows.retain(|row| row.get("checkpointMetadata").is_none());
        for row in &mut rows {
            if let Some(add) = row.get_mut("add")
                && let Some(stats) = add.get_mut("stats")
            {
                *stats = serde_json::from_str(stats.as_str().unwrap()).unwrap();
            }
            row.sort_all_objects();
        }
        rows.sort_by_cached_key(Value::to_string);
        rows
    }
    assert_eq!(normalize(combined), normalize(json_rows(&expected, false)?));
    Ok(())
}

struct FooterErrorExecutor(SyncPlanExecutor);

impl PlanExecutor for FooterErrorExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        if matches!(
            operation,
            Operation::IoOperation(crate::plans::IoOperation::ParquetFooter { .. })
        ) {
            return Err(crate::KernelError::generic(
                "injected discovery footer failure",
            ));
        }
        self.0.execute_op(operation)
    }
}

#[rstest]
#[case::duplicate_metadata("duplicate", "Duplicate checkpointMetadata")]
#[case::multiple_actions_per_row("multiple_actions", "Invalid sidecar descriptor")]
#[case::wrong_version("wrong_version", "version mismatch")]
#[case::null_metadata_version(
    "null_metadata_version",
    "whilst decoding field 'checkpointMetadata': Encountered unmasked nulls"
)]
#[case::null_path("path", "whilst decoding field 'sidecar': Encountered unmasked nulls")]
#[case::null_size(
    "sizeInBytes",
    "whilst decoding field 'sidecar': Encountered unmasked nulls"
)]
#[case::null_modification_time(
    "modificationTime",
    "whilst decoding field 'sidecar': Encountered unmasked nulls"
)]
#[case::negative_size("negative_size", "Invalid sidecar descriptor")]
#[case::hint_duplicate_metadata("hint_duplicate", "Duplicate checkpointMetadata")]
#[case::hint_negative_size("hint_negative_size", "Failed to convert sidecar size -1 to FileSize")]
#[case::hint_wrong_version("hint_wrong_version", "Checkpoint metadata version mismatch")]
#[case::late_query_error("late", "late preparation metadata error")]
#[case::footer_error("footer", "injected discovery footer failure")]
#[case::invalid_root_schema("invalid_schema", "")]
#[case::missing_root_schema("missing_schema", "")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reconstruction_validates_discovery_and_propagates_errors(
    #[case] scenario: &str,
    #[case] message: &str,
    #[values(false, true)] parquet_root: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a root or applicable hint with corrupt metadata or incomplete descriptors.
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .with_table_config(TableConfig::new().write_stats_as_struct(false))
        .with_data(0, 0)
        .build()?;
    let setup = SyncEngine::new_with_store(table.store().clone());
    let initial = Snapshot::builder_for(table.table_root()).build(&setup)?;
    let schema = schema_ref! { (&crate::actions::ADD_FIELD) };
    let batch = parse_json_impl(
        &StringArray::from(vec![add("kept.parquet", None).to_string()]),
        schema.clone(),
    )?;
    let bytes = record_batch_to_bytes(&batch);
    let descriptor = json!({"sidecar": {"path": "valid.parquet", "sizeInBytes": bytes.len(), "modificationTime": 1}});
    table
        .store()
        .put(
            &Path::from("_delta_log/_sidecars/valid.parquet"),
            bytes.into(),
        )
        .await?;
    let mut metadata = json!({"checkpointMetadata": {"version": 0, "tags": {
        "sidecarFileSchema": serde_json::to_string(&schema)?,
    }}});
    if scenario == "wrong_version" {
        metadata["checkpointMetadata"]["version"] = json!(10);
    }
    if scenario == "null_metadata_version" {
        metadata["checkpointMetadata"]["version"] = Value::Null;
    }
    if ["footer", "missing_schema"].contains(&scenario) {
        metadata["checkpointMetadata"]["tags"] = Value::Null;
    }
    if scenario == "invalid_schema" {
        metadata["checkpointMetadata"]["tags"]["sidecarFileSchema"] = json!("invalid schema");
    }
    let mut rows = vec![metadata.clone(), descriptor.clone()];
    if scenario == "multiple_actions" {
        let mut metadata_row = rows.remove(0);
        rows[0]["checkpointMetadata"] = metadata_row["checkpointMetadata"].take();
    }
    if scenario == "duplicate" {
        rows.push(metadata);
    }
    if ["path", "sizeInBytes", "modificationTime", "negative_size"].contains(&scenario) {
        let mut malformed = descriptor;
        if scenario == "negative_size" {
            malformed["sidecar"]["sizeInBytes"] = json!(-1);
        } else {
            malformed["sidecar"][scenario] = Value::Null;
        }
        rows.push(malformed);
    }
    let extension = if parquet_root { "parquet" } else { "json" };
    let filename =
        format!("00000000000000000000.checkpoint.00000000-0000-0000-0000-000000000001.{extension}");
    let bytes = if parquet_root {
        // The physical file permits NULLs; declared read-schema nullability must not hide them.
        let schema = schema_ref! {
            nullable "sidecar": { nullable "path": STRING, nullable "sizeInBytes": LONG,
                nullable "modificationTime": LONG },
            nullable "checkpointMetadata": { nullable "version": LONG,
                nullable "tags": (crate::schema::MapType::new(crate::schema::DataType::STRING,
                    crate::schema::DataType::STRING, true)) },
        };
        record_batch_to_bytes(&parse_json_impl(
            &StringArray::from(rows.iter().map(Value::to_string).collect::<Vec<_>>()),
            schema,
        )?)
    } else {
        rows.iter().join("\n").into()
    };
    let size = bytes.len();
    table
        .store()
        .put(&Path::from(format!("_delta_log/{filename}")), bytes.into())
        .await?;
    let mut segment = initial.log_segment().clone();
    segment.listed.checkpoint_parts = vec![
        crate::path::ParsedLogPath::new(crate::FileMeta::new(
            segment.log_root.join(&filename)?,
            1,
            size.try_into()?,
        ))
        .unwrap(),
    ];
    segment.checkpoint_version = Some(0);
    segment.listed.ascending_commit_files.clear();
    segment.last_checkpoint_metadata = None;
    if ["hint_duplicate", "hint_negative_size", "hint_wrong_version"].contains(&scenario) {
        let mut sidecar: crate::actions::Sidecar =
            serde_json::from_value(rows[1]["sidecar"].clone())?;
        let mut metadata: crate::actions::CheckpointMetadata =
            serde_json::from_value(rows[0]["checkpointMetadata"].clone())?;
        if scenario == "hint_wrong_version" {
            metadata.version = 10;
        }
        let mut non_file_actions = vec![HintAction::CheckpointMetadata(metadata)];
        if scenario == "hint_duplicate" {
            non_file_actions.push(non_file_actions[0].clone());
        } else if scenario == "hint_negative_size" {
            sidecar.size_in_bytes = -1;
        }
        segment.last_checkpoint_metadata = Some(LastCheckpointHint {
            version: 0,
            v2_checkpoint: Some(LastCheckpointV2 {
                path: filename,
                sidecar_files: Some(vec![sidecar]),
                non_file_actions: Some(non_file_actions),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert!(segment.checkpoint_hint_sidecars().is_some());
    }
    let snapshot = Arc::new(Snapshot::new(
        segment,
        initial.table_configuration().clone(),
    )?);
    let executor = SyncPlanExecutor::new(Some(table.store().clone()));
    let executor: Arc<dyn PlanExecutor> = match scenario {
        "late" => Arc::new(TrailingMetadataErrorExecutor(executor)),
        "footer" => Arc::new(FooterErrorExecutor(executor)),
        _ => Arc::new(executor),
    };
    let engine = DelegatingEngine::new(Arc::new(CountingEngine::new_no_io(Arc::new(
        SyncEngine::new(),
    ))))
    .with_plan_executor(executor);

    // WHEN: reconstruction discovers the predecessor with legacy handlers forbidden.
    let combined = reconstruction_plan(&snapshot, &engine, ActionSet::ALL);

    // THEN: discovery errors cannot produce partial state; invalid schema tags fall back to a
    // footer.
    if message.is_empty() {
        let combined = json_rows(&execute(&engine, combined?)?, false)?;
        assert!(
            combined
                .iter()
                .any(|row| row["add"]["path"] == "kept.parquet")
        );
    } else {
        let message = if parquet_root
            && [
                "path",
                "sizeInBytes",
                "modificationTime",
                "null_metadata_version",
            ]
            .contains(&scenario)
        {
            let field = if scenario == "null_metadata_version" {
                "version"
            } else {
                scenario
            };
            format!("Found unmasked nulls for non-nullable StructArray field \"{field}\"")
        } else {
            message.to_owned()
        };
        ::test_utils::assert_result_error_with_message(combined, &message);
    }
    Ok(())
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reconstruction_without_predecessor_needs_no_discovery(
    #[values(false, true)] v2: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a published snapshot consisting only of JSON commits.
    let features = if v2 {
        FeatureSet::new().v2_checkpoint()
    } else {
        FeatureSet::new()
    };
    let table = TestTableBuilder::new()
        .with_features(features)
        .with_log_state(LogState::with_latest_version(1))
        .with_data(1, 1)
        .build()?;
    let setup = SyncEngine::new_with_store(table.store().clone());
    let loaded = Snapshot::builder_for(table.table_root()).build(&setup)?;
    assert_eq!(loaded.log_segment().checkpoint_version, None);
    let snapshot = Arc::new(Snapshot::new(
        loaded.log_segment().clone(),
        loaded.table_configuration().clone(),
    )?);
    let exchange = Arc::new(Mutex::new((0, 0, 0)));
    let engine = DelegatingEngine::new(Arc::new(CountingEngine::new_no_io(Arc::new(
        SyncEngine::new(),
    ))))
    .with_plan_executor(Arc::new(DiscoveryObserver {
        inner: SyncPlanExecutor::new(Some(table.store().clone())),
        exchange: exchange.clone(),
    }));

    // WHEN: reconstruction is planned for the commit-only table.
    let combined = reconstruction_plan(&snapshot, &engine, ActionSet::ALL)?;

    // THEN: discovery does no I/O and replay reconstructs the commit-only table state.
    assert_eq!(*exchange.lock().unwrap(), (0, 0, 0));
    assert!(snapshot.cached_checkpoint_info().is_none());
    assert_eq!(json_rows(&execute(&engine, combined)?, false)?.len(), 3);
    Ok(())
}
