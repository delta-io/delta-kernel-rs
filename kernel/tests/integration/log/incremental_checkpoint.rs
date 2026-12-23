use std::sync::Arc;

use delta_kernel::arrow::array::{AsArray, Int32Array};
use delta_kernel::arrow::datatypes::Int32Type;
use delta_kernel::checkpoint::{
    CheckpointIneligibility, CheckpointMode, CheckpointOutcome, CheckpointResult, CheckpointSpec,
    SelectedCheckpointType, V2CheckpointNaming, V2CheckpointOptions,
};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::metrics::{CheckpointWriteMode, MetricEvent};
use delta_kernel::schema::schema_ref;
use delta_kernel::transaction::Imperative;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::{Snapshot, SnapshotRef};
use rstest::rstest;
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::TaskExecutor;
use test_utils::{
    CapturingReporter, insert_data, insert_data_and_load, install_thread_local_metrics_reporter,
    read_scan, test_table_setup_mt,
};

fn full_sidecar_spec() -> V2CheckpointOptions {
    V2CheckpointOptions::with_sidecars(None)
}

#[rstest]
#[case::full(CheckpointMode::Full, 1)]
#[case::default_inline(CheckpointMode::Full, 0)]
#[case::incremental(CheckpointMode::PreferIncremental, 2)]
#[case::strict(CheckpointMode::IncrementalOnly, 2)]
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_round_trip(
    #[case] mode: CheckpointMode,
    #[case] expected_sidecars: usize,
    #[values(
        V2CheckpointNaming::Classic,
        V2CheckpointNaming::UuidParquet,
        V2CheckpointNaming::UuidJson
    )]
    naming: V2CheckpointNaming,
) -> delta_kernel::Result<()> {
    // GIVEN: A table with a sidecar checkpoint and one new file in the tail.
    let mut options = full_sidecar_spec();
    options.naming = naming;
    let (_dir, path, engine) = test_table_setup_mt()?;
    let snapshot = create_table(&path, schema_ref! { nullable "id": INTEGER }, "test", true)
        .with_table_properties([
            ("delta.feature.v2Checkpoint", "supported"),
            ("delta.checkpointPolicy", "v2"),
            ("delta.enableRowTracking", "true"),
        ])
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter::new())?
        .unwrap_post_commit_snapshot();
    let first = insert_data_and_load(
        &Imperative::default(),
        snapshot,
        &engine,
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .await?;
    assert!(
        first
            .reader()
            .get_checkpoint_summary(engine.as_ref())?
            .is_none()
    );
    let CheckpointResult {
        outcome,
        snapshot: base,
        ..
    } = first.checkpoint(
        engine.as_ref(),
        &CheckpointSpec::UseCheckpointPolicy(options.clone()),
    )?;
    assert_eq!(outcome, CheckpointOutcome::Written);
    let (commit, _) = insert_data(
        &Imperative::default(),
        base,
        &engine,
        vec![Arc::new(Int32Array::from(vec![3]))],
    )
    .await?;
    commit.unwrap_committed();
    let latest = Snapshot::builder_for(&path).build(engine.as_ref())?;
    let summary = latest
        .reader()
        .get_checkpoint_summary(engine.as_ref())?
        .unwrap();
    assert_eq!(summary.version(), 1);
    assert_eq!(summary.average_file_actions_per_sidecar(), Some(1.0));
    // WHEN: The writer uses the requested layout for the new checkpoint.
    if expected_sidecars == 0 {
        options.sidecars = None;
    }
    let result = latest.checkpoint(
        engine.as_ref(),
        &CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions { mode, ..options }),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(result.snapshot.version(), latest.version());
    assert_eq!(result.report.fallback, None);
    let stats = result.report.completed.unwrap();
    let reused = mode != CheckpointMode::Full;
    assert_eq!(stats.num_reused_sidecars, u64::from(reused));
    assert_eq!(stats.num_add_files, 2);
    assert_eq!(stats.num_sidecars, expected_sidecars as u64);
    assert_eq!(
        result.report.output.num_sidecars_written,
        u64::from(expected_sidecars > 0)
    );
    let inherited_bytes = if reused {
        summary.sidecar_size_in_bytes()
    } else {
        0
    };
    assert_eq!(
        stats.size_in_bytes,
        result.report.output.bytes_written + inherited_bytes
    );

    // THEN: The hint identifies the actual root and accounts for inherited sidecars exactly once.
    let log = std::path::Path::new(&path).join("_delta_log");
    let hint: serde_json::Value =
        serde_json::from_slice(&std::fs::read(log.join("_last_checkpoint")).unwrap()).unwrap();
    assert_eq!(hint["sizeInBytes"], stats.size_in_bytes);
    if naming == V2CheckpointNaming::Classic {
        assert!(hint.get("v2Checkpoint").is_none());
        assert!(log.join("00000000000000000002.checkpoint.parquet").exists());
    } else {
        let root = &hint["v2Checkpoint"];
        let name = root["path"].as_str().unwrap();
        let extension = if naming == V2CheckpointNaming::UuidJson {
            ".json"
        } else {
            ".parquet"
        };
        let uuid = name
            .strip_prefix("00000000000000000002.checkpoint.")
            .unwrap()
            .strip_suffix(extension)
            .unwrap();
        assert!(uuid::Uuid::parse_str(uuid).is_ok());
        let bytes = std::fs::read(log.join(name)).unwrap();
        assert_eq!(root["sizeInBytes"], bytes.len());
        let modified = std::fs::metadata(log.join(name))
            .unwrap()
            .modified()
            .unwrap();
        let millis = modified
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        assert_eq!(root["modificationTime"], millis as i64);
        if naming == V2CheckpointNaming::UuidJson {
            let rows = serde_json::Deserializer::from_slice(&bytes)
                .into_iter::<serde_json::Value>()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(
                rows.iter()
                    .filter(|row| row["checkpointMetadata"]["version"] == 2)
                    .count(),
                1
            );
        } else {
            assert!(bytes.starts_with(b"PAR1"));
        }
    }
    // THEN: A fresh reader sees the same counts and rows, across all root formats.
    let loaded = Snapshot::builder_for(&path).build(engine.as_ref())?;
    let info = loaded
        .reader()
        .get_checkpoint_info(engine.as_ref())?
        .unwrap();
    let summary = loaded
        .reader()
        .get_checkpoint_summary(engine.as_ref())?
        .unwrap();
    assert!(Arc::ptr_eq(info.summary(), &summary));
    assert_eq!(summary.num_sidecars(), expected_sidecars);
    assert_eq!(summary.num_add_files(), Some(2));
    assert_eq!(summary.size_in_bytes(), stats.size_in_bytes);
    assert_eq!(summary.checkpoint_type(), SelectedCheckpointType::V2);
    let batches = read_scan(&loaded.scan_builder().build()?, engine)?;
    let mut values: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    values.sort_unstable();
    assert_eq!(values, [1, 2, 3]);
    Ok(())
}

async fn policy_table(
    path: &str,
    engine: &Arc<DefaultEngine<impl TaskExecutor>>,
    supported: bool,
    policy: Option<&str>,
) -> delta_kernel::Result<SnapshotRef> {
    let mut properties = Vec::new();
    if supported {
        properties.push(("delta.feature.v2Checkpoint", "supported"));
    }
    if let Some(policy) = policy {
        properties.push(("delta.checkpointPolicy", policy));
    }
    let table = create_table(path, schema_ref! { nullable "id": INTEGER }, "test", true)
        .with_table_properties(properties)
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter::new())?
        .unwrap_post_commit_snapshot();
    insert_data_and_load(
        &Imperative::default(),
        table,
        engine,
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .await
}

#[rstest]
// V1 ignores V2 layout and mode. Exercise each policy boundary once.
#[case::unsupported(false, None, CheckpointMode::Full, false)]
#[case::missing_on_v2(true, None, CheckpointMode::PreferIncremental, true)]
#[case::classic_on_v2(true, Some("classic"), CheckpointMode::IncrementalOnly, true)]
// V2 distinguishes all six combinations of layout and mode.
#[case::inline(true, Some("v2"), CheckpointMode::Full, false)]
#[case::inline_preferred(true, Some("v2"), CheckpointMode::PreferIncremental, false)]
#[case::inline_strict(true, Some("v2"), CheckpointMode::IncrementalOnly, false)]
#[case::sidecars(true, Some("v2"), CheckpointMode::Full, true)]
#[case::sidecars_preferred(true, Some("v2"), CheckpointMode::PreferIncremental, true)]
#[case::sidecars_strict(true, Some("v2"), CheckpointMode::IncrementalOnly, true)]
#[tokio::test(flavor = "multi_thread")]
async fn feature_and_policy_select_format(
    #[case] supported: bool,
    #[case] policy: Option<&str>,
    #[case] mode: CheckpointMode,
    #[case] with_sidecars: bool,
) -> delta_kernel::Result<()> {
    // GIVEN: A nonempty table without Row Tracking and a feature/policy combination.
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let (_dir, path, engine) = test_table_setup_mt()?;
    let snapshot = policy_table(&path, &engine, supported, policy).await?;
    let v2 = supported && policy == Some("v2");
    let expected = if v2 {
        SelectedCheckpointType::V2
    } else {
        SelectedCheckpointType::V1
    };
    let reason = if with_sidecars {
        CheckpointIneligibility::RowTracking
    } else {
        CheckpointIneligibility::SidecarsDisabled
    };

    // WHEN: The connector supplies V2 layout and mode preferences, including UUID naming.
    let result = snapshot.checkpoint(
        engine.as_ref(),
        &CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions {
            sidecars: with_sidecars.then(Default::default),
            naming: V2CheckpointNaming::UuidJson,
            mode,
        }),
    )?;
    let writes: Vec<_> = reporter
        .events()
        .into_iter()
        .filter_map(|event| match event {
            MetricEvent::CheckpointWriteSuccess(write) => Some((write.mode, write.fallback)),
            _ => None,
        })
        .collect();

    // THEN: IncrementalOnly skips only V2 output. V1 ignores every V2 mode and writes in full.
    if v2 && mode == CheckpointMode::IncrementalOnly {
        assert_eq!(result.outcome, CheckpointOutcome::Skipped(reason));
        assert!(Arc::ptr_eq(&snapshot, &result.snapshot));
        assert_eq!(result.report.output.bytes_written, 0);
        assert!(result.report.fallback.is_none());
        assert!(
            !std::path::Path::new(&path)
                .join("_delta_log/_last_checkpoint")
                .exists()
        );
        let attempted = if with_sidecars {
            CheckpointWriteMode::V2ReusingEligibleSidecars
        } else {
            CheckpointWriteMode::NotAttempted
        };
        assert_eq!(writes, [(attempted, None)]);
        return Ok(());
    }
    let expected_fallback = (v2 && mode == CheckpointMode::PreferIncremental).then_some(reason);
    let expected_mode = if !v2 {
        CheckpointWriteMode::V1
    } else if !with_sidecars {
        CheckpointWriteMode::V2WithoutSidecars
    } else if mode == CheckpointMode::PreferIncremental {
        CheckpointWriteMode::V2ReusingEligibleSidecars
    } else {
        CheckpointWriteMode::V2WithSidecars
    };
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(result.report.format, Some(expected));
    assert_eq!(result.report.fallback, expected_fallback);
    assert_eq!(
        result.report.output.num_sidecars_written,
        u64::from(v2 && with_sidecars)
    );
    assert_eq!(writes, [(expected_mode, expected_fallback)]);
    if !v2 {
        assert!(
            std::path::Path::new(&path)
                .join("_delta_log/00000000000000000001.checkpoint.parquet")
                .exists()
        );
    }
    let loaded = Snapshot::builder_for(&path).build(engine.as_ref())?;
    let base = loaded
        .reader()
        .get_checkpoint_info(engine.as_ref())?
        .unwrap();
    assert_eq!(base.checkpoint_type(), expected);
    assert_eq!(base.num_sidecars(), usize::from(v2 && with_sidecars));
    assert_eq!(
        loaded.table_properties().checkpoint_policy,
        snapshot.table_properties().checkpoint_policy
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn policy_changes_switch_checkpoint_format() -> delta_kernel::Result<()> {
    let (_dir, path, engine) = test_table_setup_mt()?;
    let table = create_table(&path, schema_ref! { nullable "id": INTEGER }, "test", true)
        .with_table_properties([
            ("delta.feature.v2Checkpoint", "supported"),
            ("delta.enableRowTracking", "true"),
        ])
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter::new())?
        .unwrap_post_commit_snapshot();
    let mut snapshot = insert_data_and_load(
        &Imperative::default(),
        table,
        &engine,
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .await?;

    // Seed a classic checkpoint, then switch to V2 and back.
    let spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions {
        mode: CheckpointMode::PreferIncremental,
        ..full_sidecar_spec()
    });
    let first = snapshot.checkpoint(engine.as_ref(), &spec)?;
    assert_eq!(first.report.completed_mode(), Some(CheckpointWriteMode::V1));
    assert_eq!(first.report.output.num_sidecars_written, 0);
    snapshot = first.snapshot;

    // An existing V1 checkpoint takes precedence over the request to reuse sidecars.
    let duplicate = snapshot.checkpoint(engine.as_ref(), &spec)?;
    assert_eq!(duplicate.outcome, CheckpointOutcome::AlreadyExists);
    assert_eq!(duplicate.report.format, None);
    assert_eq!(duplicate.report.fallback, None);
    assert_eq!(duplicate.report.output.bytes_written, 0);

    for policy in ["v2", "classic"] {
        let target = crate::common::write_utils::set_table_properties(
            &path,
            snapshot.table_root(),
            engine.as_ref(),
            snapshot.version(),
            &[("delta.checkpointPolicy", policy)],
        )?;
        let result = target.checkpoint(engine.as_ref(), &spec)?;
        assert_eq!(result.outcome, CheckpointOutcome::Written);
        let v2 = policy == "v2";
        let expected = if v2 {
            SelectedCheckpointType::V2
        } else {
            SelectedCheckpointType::V1
        };
        assert_eq!(result.report.format, Some(expected));
        assert_eq!(result.report.fallback.is_some(), v2);
        assert_eq!(result.report.completed.unwrap().num_reused_sidecars, 0);
        assert_eq!(result.report.output.num_sidecars_written, u64::from(v2));
        snapshot = Snapshot::builder_for(&path).build(engine.as_ref())?;
        let summary = snapshot
            .reader()
            .get_checkpoint_summary(engine.as_ref())?
            .unwrap();
        assert_eq!(summary.version(), target.version());
        assert_eq!(summary.checkpoint_type(), expected);
        assert_eq!(summary.num_sidecars(), usize::from(v2));
    }
    Ok(())
}

#[rstest]
#[case::v1_only(false, None)]
#[case::v2_classic_policy(true, Some("classic"))]
#[case::v2_policy(true, Some("v2"))]
#[tokio::test(flavor = "multi_thread")]
async fn force_v1_ignores_v2_policy(
    #[case] supported: bool,
    #[case] policy: Option<&str>,
) -> delta_kernel::Result<()> {
    // GIVEN: A nonempty table with a supported checkpoint feature and policy combination.
    let (_dir, path, engine) = test_table_setup_mt()?;
    let snapshot = policy_table(&path, &engine, supported, policy).await?;

    // WHEN: The connector explicitly requests full V1 construction.
    let result = snapshot.checkpoint(engine.as_ref(), &CheckpointSpec::ForceV1)?;

    // THEN: The written root and a fresh reader agree on V1 with its Add stored inline.
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(result.report.format, Some(SelectedCheckpointType::V1));
    assert_eq!(result.report.completed.unwrap().num_sidecars, 0);
    let reloaded = Snapshot::builder_for(&path).build(engine.as_ref())?;
    let summary = reloaded
        .reader()
        .get_checkpoint_summary(engine.as_ref())?
        .unwrap();
    assert_eq!(summary.checkpoint_type(), SelectedCheckpointType::V1);
    assert_eq!(summary.num_add_files(), Some(1));
    assert_eq!(summary.num_sidecars(), 0);
    Ok(())
}
