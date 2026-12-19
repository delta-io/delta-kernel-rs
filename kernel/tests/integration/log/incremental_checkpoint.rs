use std::num::NonZeroUsize;
use std::sync::Arc;

use delta_kernel::Snapshot;
use delta_kernel::arrow::array::{AsArray, Int32Array};
use delta_kernel::arrow::datatypes::Int32Type;
use delta_kernel::checkpoint::{
    CheckpointIneligibility, CheckpointSpec, SelectedCheckpointType, SidecarOptions,
    V2CheckpointConfig,
};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::metrics::{CheckpointWriteMode, MetricEvent};
use delta_kernel::schema::schema_ref;
use delta_kernel::snapshot::CheckpointWriteResult;
use delta_kernel::transaction::create_table::create_table;
use rstest::rstest;
use test_utils::{
    CapturingReporter, insert_data, install_thread_local_metrics_reporter, read_scan,
    test_table_setup_mt,
};

fn full_sidecar_spec() -> CheckpointSpec {
    CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
        file_actions_per_sidecar_hint: None,
    })
}

#[rstest]
#[case::full(false, Some(full_sidecar_spec()), 1)]
#[case::default_inline(false, None, 0)]
#[case::incremental(true, None, 2)]
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_round_trip(
    #[case] incremental: bool,
    #[case] spec: Option<CheckpointSpec>,
    #[case] expected_sidecars: usize,
) -> delta_kernel::Result<()> {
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
    let first = insert_data(
        snapshot,
        &engine,
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .await?
    .unwrap_post_commit_snapshot();
    assert!(
        first
            .reader()
            .get_checkpoint_summary(engine.as_ref())?
            .is_none()
    );
    let (outcome, base) = first.checkpoint(engine.as_ref(), Some(&full_sidecar_spec()))?;
    assert_eq!(outcome, CheckpointWriteResult::Written);
    insert_data(base, &engine, vec![Arc::new(Int32Array::from(vec![3]))])
        .await?
        .unwrap_committed();
    let latest = Snapshot::builder_for(&path).build(engine.as_ref())?;
    let summary = latest
        .reader()
        .get_checkpoint_summary(engine.as_ref())?
        .unwrap();
    assert_eq!(summary.version(), 1);
    assert_eq!(summary.average_file_actions_per_sidecar(), Some(1.0));
    let written_size = if incremental {
        let result = latest.checkpoint_incremental(engine.as_ref(), SidecarOptions::default())?;
        assert_eq!(result.outcome, CheckpointWriteResult::Written);
        assert_eq!(result.snapshot.version(), latest.version());
        assert_eq!(result.report.fallback, None);
        let stats = result.report.completed.expect("checkpoint must be written");
        assert_eq!(
            result.report.completed_mode(),
            Some(CheckpointWriteMode::V2ReusingEligibleSidecars)
        );
        assert_eq!(stats.num_reused_sidecars, 1);
        assert_eq!(stats.num_add_files, 2);
        assert_eq!(stats.num_sidecars, 2);
        assert_eq!(result.report.output.num_sidecars_written, 1);
        assert_eq!(
            stats.size_in_bytes,
            result.report.output.bytes_written + summary.sidecar_size_in_bytes()
        );
        Some(stats.size_in_bytes)
    } else {
        let (outcome, _) = latest.checkpoint(engine.as_ref(), spec.as_ref())?;
        assert_eq!(outcome, CheckpointWriteResult::Written);
        None
    };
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
    if let Some(size) = written_size {
        assert_eq!(summary.size_in_bytes(), size);
    }
    let result = loaded.checkpoint_incremental(engine.as_ref(), SidecarOptions::default())?;
    assert_eq!(result.outcome, CheckpointWriteResult::AlreadyExists);
    assert_eq!(result.report.output.bytes_written, 0);
    assert_eq!(result.report.completed_mode(), None);
    assert_eq!(result.report.fallback, None);
    let (outcome, _) = loaded.checkpoint(engine.as_ref(), Some(&full_sidecar_spec()))?;
    assert_eq!(outcome, CheckpointWriteResult::AlreadyExists);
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

#[rstest]
#[case::unsupported(false, None)]
#[case::missing_on_v2(true, None)]
#[case::classic_on_v2(true, Some("classic"))]
#[case::policy_v2(true, Some("v2"))]
#[tokio::test(flavor = "multi_thread")]
async fn feature_support_selects_format(
    #[case] supported: bool,
    #[case] policy: Option<&str>,
    #[values(false, true)] incremental: bool,
) -> delta_kernel::Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let (_dir, path, engine) = test_table_setup_mt()?;
    let mut properties = Vec::new();
    if supported {
        properties.push(("delta.feature.v2Checkpoint", "supported"));
    }
    if let Some(policy) = policy {
        properties.push(("delta.checkpointPolicy", policy));
    }
    let table = create_table(&path, schema_ref! { nullable "id": INTEGER }, "test", true)
        .with_table_properties(properties)
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter::new())?
        .unwrap_post_commit_snapshot();
    // A nonempty table distinguishes inline placement from an empty sidecar checkpoint.
    let snapshot = insert_data(table, &engine, vec![Arc::new(Int32Array::from(vec![1]))])
        .await?
        .unwrap_post_commit_snapshot();
    let options = SidecarOptions {
        file_actions_per_sidecar_hint: NonZeroUsize::new(50_000),
    };
    let expected = if supported {
        SelectedCheckpointType::V2
    } else {
        SelectedCheckpointType::V1
    };
    let (expected_mode, expected_fallback) = if incremental {
        let result = snapshot.checkpoint_incremental(engine.as_ref(), options)?;
        assert_eq!(result.outcome, CheckpointWriteResult::Written);
        let (mode, reason) = if supported {
            (
                CheckpointWriteMode::V2ReusingEligibleSidecars,
                CheckpointIneligibility::RowTracking,
            )
        } else {
            (
                CheckpointWriteMode::V1,
                CheckpointIneligibility::V2Unsupported,
            )
        };
        assert_eq!(result.report.format, Some(expected));
        assert_eq!(result.report.fallback, Some(reason));
        assert_eq!(
            result.report.output.num_sidecars_written,
            u64::from(supported)
        );
        (mode, Some(reason))
    } else {
        let (outcome, _) = snapshot.checkpoint(engine.as_ref(), None)?;
        assert_eq!(outcome, CheckpointWriteResult::Written);
        let mode = if supported {
            CheckpointWriteMode::V2WithoutSidecars
        } else {
            CheckpointWriteMode::V1
        };
        (mode, None)
    };
    let writes: Vec<_> = reporter
        .events()
        .into_iter()
        .filter_map(|event| match event {
            MetricEvent::CheckpointWriteSuccess(write) => Some((write.mode, write.fallback)),
            _ => None,
        })
        .collect();
    assert_eq!(writes, [(expected_mode, expected_fallback)]);
    let loaded = Snapshot::builder_for(&path).build(engine.as_ref())?;
    let base = loaded
        .reader()
        .get_checkpoint_info(engine.as_ref())?
        .unwrap();
    assert_eq!(base.checkpoint_type(), expected);
    assert_eq!(base.num_sidecars(), usize::from(incremental && supported));
    assert_eq!(
        loaded.table_properties().checkpoint_policy,
        snapshot.table_properties().checkpoint_policy
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn policy_changes_preserve_sidecar_reuse_on_v2_tables() -> delta_kernel::Result<()> {
    let (_dir, path, engine) = test_table_setup_mt()?;
    let table = create_table(&path, schema_ref! { nullable "id": INTEGER }, "test", true)
        .with_table_properties([
            ("delta.feature.v2Checkpoint", "supported"),
            ("delta.enableRowTracking", "true"),
        ])
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter::new())?
        .unwrap_post_commit_snapshot();
    let mut snapshot = insert_data(table, &engine, vec![Arc::new(Int32Array::from(vec![1]))])
        .await?
        .unwrap_post_commit_snapshot();

    // Seed a full V2 checkpoint without a policy, then change only the policy between writes.
    let options = SidecarOptions::default();
    let first = snapshot.checkpoint_incremental(engine.as_ref(), options)?;
    assert_eq!(
        first.report.completed_mode(),
        Some(CheckpointWriteMode::V2WithSidecars)
    );
    assert_eq!(first.report.output.num_sidecars_written, 1);
    snapshot = first.snapshot;
    for policy in ["v2", "classic"] {
        let target = crate::common::write_utils::set_table_properties(
            &path,
            snapshot.table_root(),
            engine.as_ref(),
            snapshot.version(),
            &[("delta.checkpointPolicy", policy)],
        )?;
        let result = target.checkpoint_incremental(engine.as_ref(), options)?;
        assert_eq!(result.outcome, CheckpointWriteResult::Written);
        assert_eq!(result.report.fallback, None);
        assert_eq!(result.report.completed.unwrap().num_reused_sidecars, 1);
        assert_eq!(result.report.output.num_sidecars_written, 0);
        snapshot = Snapshot::builder_for(&path).build(engine.as_ref())?;
        let summary = snapshot
            .reader()
            .get_checkpoint_summary(engine.as_ref())?
            .unwrap();
        assert_eq!(summary.version(), target.version());
        assert_eq!(summary.checkpoint_type(), SelectedCheckpointType::V2);
        assert_eq!(summary.num_sidecars(), 1);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn existing_version_precedes_reuse_checks() -> delta_kernel::Result<()> {
    let (_dir, path, engine) = test_table_setup_mt()?;
    let snapshot = create_table(&path, schema_ref! { nullable "id": INTEGER }, "test", true)
        .with_table_properties([
            ("delta.feature.v2Checkpoint", "supported"),
            ("delta.checkpointPolicy", "classic"),
        ])
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter::new())?
        .unwrap_post_commit_snapshot();
    // The legacy API uses feature support alone and can leave a V2 root under classic policy.
    let (_, existing) = snapshot.checkpoint(engine.as_ref(), None)?;
    let info = existing
        .reader()
        .get_checkpoint_info(engine.as_ref())?
        .unwrap();
    assert_eq!(info.checkpoint_type(), SelectedCheckpointType::V2);
    let result = existing.checkpoint_incremental(engine.as_ref(), SidecarOptions::default())?;
    assert_eq!(result.outcome, CheckpointWriteResult::AlreadyExists);
    assert_eq!(result.report.format, None);
    assert_eq!(result.report.fallback, None);
    assert_eq!(result.report.output.bytes_written, 0);
    Ok(())
}
