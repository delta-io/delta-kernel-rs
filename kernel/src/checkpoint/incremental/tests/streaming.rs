use super::*;

#[rstest]
#[case::older_remove_a(create_remove_action("A"), vec!["B", "D"], None)]
#[case::older_stats_only_add_a(
    stats_only_add_a(),
    vec!["A", "B", "D"],
    Some(r#"{"numRecords":7}"#)
)]
#[tokio::test(flavor = "multi_thread")]
async fn late_tail_rejection_skips_or_reuses_the_written_sidecar(
    #[case] older_action: Action,
    #[case] expected_active: Vec<&str>,
    #[case] expected_a_stats: Option<&str>,
    #[values(1, 50_000)] hint: usize,
    #[values(CheckpointMode::PreferIncremental, CheckpointMode::IncrementalOnly)]
    mode: CheckpointMode,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: A base checkpoint followed by a conflicting action and a newer append.
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A"]).await?;
    write_commit_to_store(
        &store,
        vec![
            create_add_action("B"),
            txn(0),
            Action::DomainMetadata(DomainMetadata::new("app.test".into(), "old".into())),
        ],
        1,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(engine.as_ref())?
        .checkpoint(
            engine.as_ref(),
            &sidecar_spec(CheckpointMode::Full, Some(1)),
        )?;
    let (base_root, base_leaves) = checkpoint_rows(&store, 1).await;
    let inherited = sidecars(&base_root);
    assert_eq!(inherited.len(), 2);
    write_commit_to_store(
        &store,
        vec![
            older_action,
            txn(1),
            Action::DomainMetadata(DomainMetadata::remove("app.test".into(), "old".into())),
        ],
        2,
    )
    .await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 3).await?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites {
        partial_tail: hint > 1,
        ..Default::default()
    }));
    let tracked = tracked_tail_engine(engine.clone(), state.clone(), false);
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let target = latest_with_crc(&store, expected_active.len()).await?;
    // WHEN: The older tail action touches the base after a new sidecar has been written.
    let result = target.checkpoint(&tracked, &sidecar_spec(mode, Some(hint)))?;
    let event = single_checkpoint_success(&reporter);
    // THEN: A strict attempt keeps its work metrics and publishes neither root nor hint.
    if mode == CheckpointMode::IncrementalOnly {
        let reason = CheckpointIneligibility::InheritedFile;
        assert_eq!(result.outcome, CheckpointOutcome::Skipped(reason));
        assert_eq!(event.outcome, CheckpointWriteOutcome::Skipped(reason));
        assert!(Arc::ptr_eq(&target, &result.snapshot));
        assert!(result.report.fallback.is_none());
        assert!(result.report.completed.is_none());
        assert_eq!(result.report.output.num_sidecars_written, 1);
        assert_eq!(state.lock().unwrap().written_sidecars.len(), 1);
        assert_eq!(result.report.processing.num_actions_from_checkpoint, 0);
        assert_eq!(state.lock().unwrap().base_root_reads, 0);
        assert_unpublished(&store, 3, 1).await;
        return Ok(());
    }
    // THEN: A preferred attempt continues with full reconstruction, reusing its tail output.
    assert_eq!(event.fallback, result.report.fallback);
    assert!(event.to_string().contains("fallback=inherited_file"));
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::InheritedFile)
    );
    assert_eq!(
        result.report.completed_mode(),
        Some(CheckpointWriteMode::V2WithSidecars)
    );
    assert_eq!(result.outcome, CheckpointOutcome::Written);

    let observed = state.lock().unwrap().clone();
    assert_eq!(observed.tail_batches, 2);
    let (root, leaves) = checkpoint_rows(&store, 3).await;
    let final_sidecars = sidecars(&root);
    assert!(inherited.is_disjoint(&final_sidecars));
    let stats = result.report.completed.unwrap();
    assert_eq!(stats.num_reused_sidecars, 0);
    assert_eq!(stats.num_sidecars, final_sidecars.len() as u64);
    assert_eq!(
        result.report.output.num_sidecars_written,
        final_sidecars.len() as u64
    );
    assert_eq!(
        result.report.processing.num_actions_from_checkpoint,
        (base_root.len() + base_leaves.len()) as u64
    );
    let written_names: HashSet<_> = observed
        .written_sidecars
        .iter()
        .map(|path| path.rsplit('/').next().unwrap().to_owned())
        .collect();
    assert_eq!(
        final_sidecars, written_names,
        "no written sidecar is abandoned"
    );
    assert_eq!(active_paths(&leaves), expected_active);
    let actual_a_stats = leaves
        .iter()
        .find(|row| row["add"]["path"] == "A")
        .and_then(|row| row["add"]["stats"].as_str());
    assert_eq!(actual_a_stats, expected_a_stats);
    let fresh = Snapshot::builder_for("memory:///").build(engine.as_ref())?;
    for view in [&result.snapshot, &fresh] {
        assert_eq!(view.log_segment().checkpoint_version, Some(3));
        assert!(view.log_segment().listed.ascending_commit_files.is_empty());
        assert_eq!(
            view.reader()
                .get_app_id_version("checkpoint-test", engine.as_ref())?,
            Some(1)
        );
        assert_eq!(
            view.reader()
                .get_domain_metadata("app.test", engine.as_ref())?,
            None
        );
    }
    assert_hint_counts(&store, 3).await;
    Ok(())
}

#[rstest]
#[case::tail(true, "injected older-tail JSON error")]
#[case::sidecar(false, "injected inherited-sidecar read failure")]
#[tokio::test(flavor = "multi_thread")]
async fn read_failure_after_tail_flush_preserves_base_checkpoint(
    #[case] fail_on_tail: bool,
    #[case] message: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: The newest commit can flush before the older Remove forces fallback.
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A", "B"]).await?;
    write_commit_to_store(&store, vec![create_remove_action("A")], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 2).await?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites {
        fail_on_inherited_read: !fail_on_tail,
        ..Default::default()
    }));
    let failing = tracked_tail_engine(engine.clone(), state.clone(), fail_on_tail);
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let target = latest_with_crc(&store, 2).await?;

    // WHEN: Reading the older commit or the inherited sidecar fails.
    let error = target
        .checkpoint(
            &failing,
            &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
        )
        .unwrap_err();

    // THEN: Report completed sidecars and leave the original checkpoint readable.
    assert!(error.to_string().contains(message), "{error}");
    let observed = state.lock().unwrap().clone();
    assert_eq!(
        observed.written_sidecars.len(),
        if fail_on_tail { 1 } else { 2 }
    );
    assert_eq!(observed.base_root_reads > 0, !fail_on_tail);
    let failure = reporter
        .events()
        .into_iter()
        .find_map(|event| match event {
            MetricEvent::CheckpointWriteFailure(failure) => Some(failure),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        failure.output_stats.num_sidecars_written,
        observed.written_sidecars.len() as u64
    );
    assert!(failure.output_stats.bytes_written > 0);
    assert_unpublished(&store, 2, 0).await;
    assert_hint_counts(&store, 0).await;
    Ok(())
}
