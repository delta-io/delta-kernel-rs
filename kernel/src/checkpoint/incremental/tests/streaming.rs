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
        assert_eq!(
            result.report.processing.num_actions_from_checkpoint,
            base_root.len() as u64
        );
        assert!(
            store
                .head(&Path::from(
                    "_delta_log/00000000000000000003.checkpoint.parquet"
                ))
                .await
                .is_err()
        );
        assert_hint_counts(&store, 1).await;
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
    let expected_reads = HashMap::from([
        ("00000000000000000003.json".to_owned(), 1),
        ("00000000000000000002.json".to_owned(), 1),
    ]);
    assert_eq!(observed.tail_requests, expected_reads);
    assert_eq!(observed.tail_batches, expected_reads);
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
        (2 * base_root.len() + base_leaves.len()) as u64
    );
    let mut written_names = HashSet::new();
    let mut d_sidecars = Vec::new();
    for path in &observed.written_sidecars {
        let url = Url::parse(path)?;
        let filename = url.path().rsplit('/').next().unwrap().to_owned();
        written_names.insert(filename.clone());
        let rows = parquet_rows(&store, url.path().trim_start_matches('/')).await;
        if rows.iter().any(|row| row["add"]["path"] == "D") {
            d_sidecars.push(filename);
        }
    }
    assert_eq!(d_sidecars.len(), 1, "Add D must be written to one sidecar");
    assert!(final_sidecars.contains(&d_sidecars[0]));
    assert_eq!(
        final_sidecars, written_names,
        "no written sidecar is abandoned"
    );
    assert_eq!(
        leaves
            .iter()
            .filter(|row| row["add"]["path"] == "D")
            .count(),
        1,
        "Add D must not be replayed into another sidecar"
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
    let txns: Vec<_> = root
        .iter()
        .filter(|row| row["txn"]["appId"] == "checkpoint-test")
        .collect();
    assert_eq!(txns.len(), 1);
    assert_eq!(txns[0]["txn"]["version"], 1);
    assert!(
        root.iter()
            .all(|row| row["domainMetadata"]["domain"] != "app.test")
    );
    assert_hint_counts(&store, 3).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn reuse_reads_each_tail_json_once_without_inherited_sidecar_io()
-> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A", "B"]).await?;
    let (base_root, base_leaves) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    assert!(base_leaves.iter().all(|row| row["add"]["path"] != "D"));
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 2).await?;
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let target = latest_with_crc(&store, 3).await?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites::default()));
    let guarded = guarded_engine(store.clone(), &inherited)?;
    let tracked = tracked_tail_engine(Arc::new(guarded), state.clone(), false);
    let result = target.checkpoint(
        &tracked,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;

    assert_eq!(
        result.snapshot.known_checkpoint_type(),
        Some(crate::checkpoint::SelectedCheckpointType::V2)
    );
    let event = single_checkpoint_success(&reporter);
    assert_eq!(event.mode, CheckpointWriteMode::V2ReusingEligibleSidecars);
    let CheckpointWriteOutcome::Written { stats } = event.outcome else {
        panic!("expected a written checkpoint");
    };
    assert_eq!(stats.num_reused_sidecars, inherited.len() as u64);
    assert_eq!(stats.num_sidecars, inherited.len() as u64 + 1);
    assert_eq!(event.output_stats.num_sidecars_written, 1);
    let observed = state.lock().unwrap().clone();
    let expected_reads = HashMap::from([
        ("00000000000000000002.json".to_owned(), 1),
        ("00000000000000000001.json".to_owned(), 1),
    ]);
    assert_eq!(observed.tail_requests, expected_reads);
    assert_eq!(observed.tail_batches, expected_reads);
    let (root, leaves) = checkpoint_rows(&store, 2).await;
    let final_sidecars = sidecars(&root);
    assert!(inherited.is_subset(&final_sidecars));
    assert_eq!(final_sidecars.len(), inherited.len() + 1);
    assert_eq!(observed.written_sidecars.len(), 1);
    let written = Url::parse(&observed.written_sidecars[0])?;
    assert!(final_sidecars.contains(written.path().rsplit('/').next().unwrap()));
    assert_eq!(active_paths(&leaves), ["A", "B", "D"]);
    assert_hint_counts(&store, 2).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn late_tail_json_error_after_sidecar_flush_does_not_publish_root_or_hint()
-> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A"]).await?;
    write_commit_to_store(&store, vec![create_remove_action("A")], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 2).await?;
    let target = latest_with_crc(&store, 1).await?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites::default()));
    let tracked = tracked_tail_engine(engine, state.clone(), true);
    let result = target.checkpoint(
        &tracked,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    );
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("injected older-tail JSON error")
    );
    assert!(
        !state.lock().unwrap().written_sidecars.is_empty(),
        "error must follow a completed Add D sidecar write"
    );
    assert!(
        store
            .head(&Path::from(
                "_delta_log/00000000000000000002.checkpoint.parquet"
            ))
            .await
            .is_err()
    );
    let hint: Value = serde_json::from_slice(
        &store
            .get(&Path::from("_delta_log/_last_checkpoint"))
            .await?
            .bytes()
            .await?,
    )?;
    assert_eq!(hint["version"], 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn inherited_sidecar_read_error_after_tail_flush_preserves_base_checkpoint()
-> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A", "B"]).await?;
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    let hint_before = store
        .get(&Path::from("_delta_log/_last_checkpoint"))
        .await?
        .bytes()
        .await?;
    write_commit_to_store(&store, vec![create_remove_action("A")], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 2).await?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites {
        fail_on_inherited_read: inherited.clone(),
        ..Default::default()
    }));
    let failing = tracked_tail_engine(engine.clone(), state.clone(), false);
    let reporter = Arc::new(CapturingReporter::default());
    let (version, error) = {
        // The snapshot and its child checkpoint span must use the same tracing subscriber.
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let target = latest_with_crc(&store, 2).await?;
        let error = target
            .checkpoint(
                &failing,
                &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
            )
            .unwrap_err();
        (target.version(), error)
    };
    assert!(
        error
            .to_string()
            .contains("injected inherited-sidecar read failure")
    );
    let observed = state.lock().unwrap().clone();
    assert!(
        !observed.written_sidecars.is_empty(),
        "late failure must follow a completed Add D sidecar write"
    );
    let events = reporter.events();
    let mut writes = events.iter().filter(|event| {
        matches!(
            event,
            MetricEvent::CheckpointWriteFailure(_) | MetricEvent::CheckpointWriteSuccess(_)
        )
    });
    let Some(MetricEvent::CheckpointWriteFailure(failure)) = writes.next() else {
        panic!("expected a checkpoint failure event, got {events:?}");
    };
    assert!(writes.next().is_none());
    assert_eq!(failure.version, version);
    assert!(failure.processing_stats.num_actions_from_log_tail > 0);
    assert_eq!(
        failure.output_stats.num_sidecars_written,
        observed.written_sidecars.len() as u64
    );
    assert!(failure.output_stats.bytes_written > 0);
    let expected_reads = HashMap::from([
        ("00000000000000000002.json".to_owned(), 1),
        ("00000000000000000001.json".to_owned(), 1),
    ]);
    assert_eq!(observed.tail_requests, expected_reads);
    assert_eq!(observed.tail_batches, expected_reads);
    assert!(
        store
            .head(&Path::from(
                "_delta_log/00000000000000000002.checkpoint.parquet"
            ))
            .await
            .is_err()
    );
    let hint_after = store
        .get(&Path::from("_delta_log/_last_checkpoint"))
        .await?
        .bytes()
        .await?;
    assert_eq!(hint_after, hint_before);

    let prior = Snapshot::builder_for("memory:///")
        .at_version(0)
        .build(engine.as_ref())?;
    assert_eq!(prior.log_segment().checkpoint_version, Some(0));
    let (root, leaves) = checkpoint_rows(&store, 0).await;
    assert_eq!(sidecars(&root), inherited);
    assert_eq!(active_paths(&leaves), ["A", "B"]);
    Ok(())
}
