use std::sync::{Arc, Mutex};

use ::test_utils::add_commit;
use ::test_utils::table_builder::{FeatureSet, LogState, TestTableBuilder};
use futures::TryStreamExt as _;
use itertools::Itertools as _;
use rstest::rstest;
use serde_json::{Value, json};

use super::tests::add;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::CheckpointMetadata;
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::last_checkpoint_hint::{
    HintAction, LAST_CHECKPOINT_SIDECARS_THRESHOLD, LastCheckpointHint, LastCheckpointV2,
};
use crate::log_segment::LogSegment;
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::path::Path;
use crate::plans::{Operation, Plan, PlanExecutor, PlanResult};
use crate::unit_test_utils::plans::{execute_plan as execute, json_rows};
use crate::unit_test_utils::{copy_test_table, load_test_table};
use crate::{Engine, KernelResult, Snapshot, SnapshotRef};

fn reconstruction_plan(
    snapshot: &SnapshotRef,
    engine: &dyn Engine,
    actions: ActionSet,
) -> crate::Result<Plan> {
    let writer = snapshot.clone().create_checkpoint_writer(engine)?;
    Ok(writer
        .metadata_planner(engine.require_plan_executor()?.as_ref(), actions)?
        .replay()?
        .build()?)
}

struct DiscoveryObserver {
    inner: SyncPlanExecutor,
    exchange: Mutex<Vec<(usize, usize)>>,
}

impl PlanExecutor for DiscoveryObserver {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        let result = self.inner.execute_op(operation)?;
        let PlanResult::Data(batches) = result else {
            return Ok(result);
        };
        let batches = batches
            .map(|batch| batch?.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;
        let rows = json_rows(&batches, false)?;
        self.exchange
            .lock()
            .unwrap()
            .push((rows.len(), serde_json::to_vec(&rows)?.len()));
        Ok(PlanResult::Data(Box::new(batches.into_iter().map(
            |batch| Ok(Box::new(ArrowEngineData::new(batch)) as _),
        ))))
    }
}

fn executor_only(executor: Arc<dyn PlanExecutor>) -> DelegatingEngine {
    DelegatingEngine::new(Arc::new(CountingEngine::new_no_io(Arc::new(
        SyncEngine::new(),
    ))))
    .with_plan_executor(executor)
}

fn replay_live_adds(segment: LogSegment, loaded: &Snapshot) -> crate::Result<(usize, Vec<Value>)> {
    let observer = Arc::new(DiscoveryObserver {
        inner: SyncPlanExecutor::default(),
        exchange: Mutex::default(),
    });
    let engine = executor_only(observer.clone());
    let snapshot = Arc::new(Snapshot::new(
        segment,
        loaded.table_configuration().clone(),
    )?);
    let plan = reconstruction_plan(&snapshot, &engine, ActionSet::live_adds())?;
    let discovery = observer.exchange.lock().unwrap().len();
    Ok((discovery, json_rows(&execute(&engine, plan)?, false)?))
}

fn add_paths(rows: &[Value]) -> Vec<String> {
    rows.iter()
        .filter_map(|row| row["add"]["path"].as_str().map(str::to_owned))
        .sorted()
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reconstruction_keeps_predecessor_descriptors_in_engine()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: real persisted sidecars beyond the hint cap, with a fixed one-commit tail.
    let mut observations = Vec::new();
    for sidecar_count in [3, LAST_CHECKPOINT_SIDECARS_THRESHOLD + 7] {
        let checkpoint_version = u64::try_from(sidecar_count)?;
        let table = TestTableBuilder::new()
            .with_features(FeatureSet::new().v2_checkpoint())
            .with_data(1, 1)
            .with_log_state(
                LogState::with_latest_version(checkpoint_version)
                    .with_checkpoint_at([checkpoint_version])
                    .with_sidecars_if_enabled(Some(1)),
            )
            .build()?;
        let setup = SyncEngine::new_with_store(table.store().clone());
        let predecessor = Snapshot::builder_for(table.table_root()).build(&setup)?;
        let writer = predecessor.create_checkpoint_writer(&setup)?;
        let batches = writer
            .checkpoint_data(&setup)?
            .map(|batch| batch?.apply_selection_vector()?.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;
        let mut expected = add_paths(&json_rows(&batches, false)?);
        let removed = expected.remove(0);
        let files: Vec<_> = table
            .store()
            .list(Some(&Path::from("_delta_log/_sidecars")))
            .try_collect()
            .await?;
        assert_eq!(files.len(), sidecar_count);
        add_commit(
            table.table_root(),
            table.store().as_ref(),
            checkpoint_version + 1,
            [
                json!({"remove":{"path":removed,"deletionTimestamp":0,"dataChange":true}}),
                add("tail.parquet", None),
            ]
            .iter()
            .join("\n"),
        )
        .await?;
        let loaded = Snapshot::builder_for(table.table_root()).build(&setup)?;
        let mut segment = loaded.log_segment().clone();
        assert_eq!(segment.checkpoint_version, Some(checkpoint_version));
        segment.last_checkpoint_metadata = None;
        let snapshot = Arc::new(Snapshot::new(
            segment,
            loaded.table_configuration().clone(),
        )?);
        let observer = Arc::new(DiscoveryObserver {
            inner: SyncPlanExecutor::new(Some(table.store().clone())),
            exchange: Mutex::default(),
        });
        let engine = executor_only(observer.clone());

        // WHEN: the writer plans replay of both file and non-file actions.
        let combined = reconstruction_plan(&snapshot, &engine, ActionSet::ALL)?;
        assert!(snapshot.cached_checkpoint_info().is_none());
        let exchange = observer.exchange.lock().unwrap().clone();
        let [(1, bytes)] = exchange.as_slice() else {
            panic!("expected one discovery row, got {exchange:?}");
        };

        // THEN: the root metadata survives and the tail remove suppresses the older add.
        let rows = json_rows(&execute(&setup, combined)?, false)?;
        expected.push("tail.parquet".to_owned());
        expected.sort();
        assert_eq!(add_paths(&rows), expected);
        assert_eq!(
            rows.iter().filter(|row| !row["protocol"].is_null()).count(),
            1
        );
        assert_eq!(
            rows.iter().filter(|row| !row["metaData"].is_null()).count(),
            1
        );

        // WHEN: sidecar files are deleted before planning non-content replay.
        for file in files {
            table.store().delete(&file.location).await?;
        }
        let non_content = reconstruction_plan(
            &snapshot,
            &engine,
            ActionSet {
                live_adds: false,
                include_tombstones: false,
                ..ActionSet::ALL
            },
        )?;
        // THEN: non-content replay needs neither sidecar discovery nor sidecar reads.
        assert_eq!(*observer.exchange.lock().unwrap(), exchange);
        assert_eq!(json_rows(&execute(&setup, non_content)?, false)?.len(), 2);
        observations.push(*bytes);
    }
    assert!(
        observations[1] <= observations[0] + 8,
        "only numeric field widths may grow: {observations:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reconstruction_requires_metadata_and_sidecars_to_prefetch()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a persisted UUID-named checkpoint with a complete hint and a one-commit tail.
    let (table_root, _tempdir) = copy_test_table("v2-json-sidecars-struct-stats-only")?;
    add_commit(
        table_root.as_str(),
        &crate::object_store::local::LocalFileSystem::new(),
        6,
        add("tail.parquet", None).to_string(),
    )
    .await?;
    let loaded = Snapshot::builder_for(table_root).build(&SyncEngine::new())?;
    let replay = |change_hint: fn(&mut LastCheckpointV2)| {
        let mut segment = loaded.log_segment().clone();
        let hint = segment.last_checkpoint_metadata.as_mut().unwrap();
        change_hint(hint.v2_checkpoint.as_mut().unwrap());
        replay_live_adds(segment, &loaded)
    };

    // WHEN: planning uses the complete hint and then omits each required field in turn.
    let (complete, complete_rows) = replay(|_| {})?;
    // THEN: each incomplete hint requires discovery, without changing the live adds.
    assert_eq!(complete, 0);
    assert_eq!(complete_rows.len(), 6);
    assert!(
        complete_rows
            .iter()
            .any(|row| row["add"]["path"] == "tail.parquet")
    );
    let incomplete: [fn(&mut LastCheckpointV2); 3] = [
        |hint| {
            hint.non_file_actions
                .as_mut()
                .unwrap()
                .retain(|action| !matches!(action, HintAction::CheckpointMetadata(_)));
        },
        |hint| hint.sidecar_files = None,
        |hint| {
            let sidecars = hint.sidecar_files.as_mut().unwrap();
            sidecars.resize(LAST_CHECKPOINT_SIDECARS_THRESHOLD + 1, sidecars[0].clone());
        },
    ];
    for change_hint in incomplete {
        let (discovery, rows) = replay(change_hint)?;
        assert_eq!(discovery, 1);
        assert_eq!(rows, complete_rows);
    }
    Ok(())
}

#[test]
fn checkpoint_reconstruction_accepts_a_present_empty_sidecar_list() -> crate::Result<()> {
    // GIVEN: an inline V2 checkpoint with a complete hint and no sidecars.
    let (_, loaded, _tempdir) = load_test_table("v2-checkpoints-parquet-without-sidecars")?;
    let mut segment = loaded.log_segment().clone();
    let root = &segment.listed.checkpoint_parts[0];
    segment.last_checkpoint_metadata = Some(LastCheckpointHint {
        version: root.version,
        v2_checkpoint: Some(LastCheckpointV2 {
            path: root.filename.clone(),
            sidecar_files: Some(Vec::new()),
            non_file_actions: Some(vec![HintAction::CheckpointMetadata(
                CheckpointMetadata::new(root.version_as_i64()?, None),
            )]),
            ..Default::default()
        }),
        ..Default::default()
    });

    // WHEN: the same checkpoint is reconstructed with and without the hint.
    let (with_hint, rows) = replay_live_adds(segment, &loaded)?;
    let (without_hint, expected) = replay_live_adds(loaded.log_segment().clone(), &loaded)?;

    // THEN: only unhinted replay needs root-action discovery, and both read inline adds.
    assert_eq!([with_hint, without_hint], [0, 1]);
    assert!(!expected.is_empty());
    assert_eq!(rows, expected);
    Ok(())
}

#[rstest]
#[case::negative_root(false, -1, "Invalid sidecar descriptor")]
#[case::negative_hint(true, -1, "Failed to convert sidecar size -1")]
#[case::empty_root(false, 0, "Invalid sidecar descriptor")]
#[case::empty_hint(true, 0, "Sidecar size must be positive")]
fn checkpoint_reconstruction_rejects_a_malformed_trailing_descriptor(
    #[case] use_hint: bool,
    #[case] size: i64,
    #[case] message: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a malformed descriptor after the valid descriptors in the hint or root.
    let (table_root, _tempdir) = copy_test_table("v2-json-sidecars-struct-stats-only")?;
    let loaded = Snapshot::builder_for(table_root).build(&SyncEngine::new())?;
    let mut segment = loaded.log_segment().clone();
    let hint = segment.last_checkpoint_metadata.as_mut().unwrap();
    let sidecars = hint
        .v2_checkpoint
        .as_mut()
        .unwrap()
        .sidecar_files
        .as_mut()
        .unwrap();
    let mut invalid = sidecars[0].clone();
    invalid.size_in_bytes = size;
    if use_hint {
        sidecars.push(invalid);
    } else {
        segment.last_checkpoint_metadata = None;
        let root = &mut segment.listed.checkpoint_parts[0].location;
        let path = root.location.to_file_path().unwrap();
        let contents = std::fs::read_to_string(&path)?;
        let descriptor = json!({"sidecar": invalid});
        let contents = format!("{}\n{descriptor}\n", contents.trim_end());
        root.size = contents.len().try_into()?;
        std::fs::write(path, contents)?;
    }
    let snapshot = Arc::new(Snapshot::new(
        segment,
        loaded.table_configuration().clone(),
    )?);
    let engine = executor_only(Arc::new(SyncPlanExecutor::default()));

    // WHEN: the writer plans live-add replay.
    let result = reconstruction_plan(&snapshot, &engine, ActionSet::live_adds());

    // THEN: a malformed descriptor outside the summary still fails planning.
    ::test_utils::assert_result_error_with_message(result, message);
    Ok(())
}
