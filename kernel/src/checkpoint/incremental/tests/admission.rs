use super::*;

#[tokio::test]
async fn blind_append_with_row_tracking_supported_but_disabled_falls_back() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let metadata = create_metadata_action_with_config(HashMap::from([
        ("delta.enableRowTracking".into(), "false".into()),
        ("delta.checkpointPolicy".into(), "v2".into()),
    ]));
    write_commit_to_store(
        &store,
        vec![
            metadata,
            create_v2_checkpoint_protocol_action(),
            create_add_action("A"),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, None))?;

    // Even a fresh file version and an explicit blind append cannot replace enablement.
    let append = CommitInfo::new(1, None, Some("WRITE".into()), None, true);
    write_commit_to_store(
        &store,
        vec![Action::CommitInfo(append), create_add_action("B")],
        1,
    )
    .await?;
    let result = latest_with_crc(&store, 2).await?.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::RowTracking)
    );
    let stats = result.report.completed.unwrap();
    assert_eq!(stats.num_add_files, 2);
    assert_eq!(stats.num_reused_sidecars, 0);

    Ok(())
}

#[rstest]
#[case::unknown_policy("other")]
#[case::v2_without_support("v2")]
#[tokio::test(flavor = "multi_thread")]
async fn policy_cannot_grant_v2_support(#[case] policy: &str) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let metadata = create_metadata_action_with_config(HashMap::from([(
        "delta.checkpointPolicy".into(),
        policy.into(),
    )]));
    let protocol = Action::Protocol(Protocol::try_new_legacy(1, 2)?);
    write_commit_to_store(&store, vec![metadata, protocol], 0).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let result = snapshot.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(
        result.report.completed_mode(),
        Some(CheckpointWriteMode::V1)
    );
    assert_eq!(result.report.fallback, None);
    assert_eq!(result.report.output.num_sidecars_written, 0);
    Ok(())
}

#[tokio::test]
async fn duplicate_checkpoint_skips_all_io_for_every_request() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let engine = crate::engine::CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    for mode in [
        CheckpointMode::Full,
        CheckpointMode::IncrementalOnly,
        CheckpointMode::PreferIncremental,
    ] {
        let result = snapshot.checkpoint(&engine, &sidecar_spec(mode, Some(1)))?;
        assert_eq!(result.outcome, CheckpointOutcome::AlreadyExists);
        assert!(Arc::ptr_eq(&result.snapshot, &snapshot));
        assert_eq!(result.report.format, None);
        assert_eq!(result.report.completed_mode(), None);
        assert!(result.report.completed.is_none());
        assert!(result.report.fallback.is_none());
        assert_eq!(result.report.processing, Default::default());
        assert_eq!(result.report.output, Default::default());
    }
    Ok(())
}

#[tokio::test]
async fn restore_repeating_protocol_blocks_reuse_of_legacy_tombstone() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_actions_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            Action::Remove(Remove {
                path: "old".into(),
                deletion_timestamp: Some(i64::MAX),
                ..Default::default()
            }),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, &sidecar_spec(CheckpointMode::Full, None))?;
    // The restored Add gets the current version. Only the repeated protocol disqualifies it.
    write_commit_to_store(
        &store,
        vec![
            commit_info(Some("RESTORE")),
            create_add_action("old"),
            create_v2_checkpoint_protocol_action(),
        ],
        1,
    )
    .await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let result = snapshot.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(result.report.selected_tail_actions, Some(2));
    assert_eq!(result.report.output.num_sidecars_written, 1);
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::ProtocolChange)
    );
    let stats = result.report.completed.unwrap();
    assert_eq!(
        (
            stats.num_add_files,
            stats.num_remove_files,
            stats.num_reused_sidecars
        ),
        (1, 0, 0)
    );
    let (_, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[0]["add"]["path"], "old");
    assert_eq!(leaves[0]["add"]["defaultRowCommitVersion"], 1);
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[case::backfill(false, CheckpointIneligibility::MetadataTransition)]
#[case::protocol(true, CheckpointIneligibility::IncompatibleBase)]
#[tokio::test]
async fn target_tracking_cannot_prove_base_tracking(
    #[case] change_protocol: bool,
    #[case] reason: CheckpointIneligibility,
) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    let original = Snapshot::builder_for("memory:///").build(&engine)?;
    let updated = Action::Metadata(original.table_configuration().metadata().clone());
    write_commit_to_store(&store, vec![updated, create_add_action("A")], 1).await?;
    let latest = Snapshot::builder_for("memory:///").build(&engine)?;
    write_crc_to_store(&store, &latest, 1).await?;
    if change_protocol {
        base.iter_mut()
            .find_map(|row| row.get_mut("protocol"))
            .unwrap()["writerFeatures"] = json!(["v2Checkpoint", "domainMetadata"]);
    } else {
        base.iter_mut()
            .find_map(|row| row.get_mut("metaData"))
            .unwrap()["configuration"]["delta.enableRowTracking"] = json!("false");
    }
    replace_base_root_with_json(&store, &base).await;
    let target = Snapshot::builder_for("memory:///").build(&engine)?;
    let result = target.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(result.report.fallback, Some(reason));
    assert_eq!(result.report.completed.unwrap().num_reused_sidecars, 0);
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_disjoint(&sidecars(&root)));
    Ok(())
}

#[rstest]
#[case::default_expires(30, None, false)]
#[case::extended_reuses(30, Some(36), true)]
#[case::shorter_expires(2, Some(1), false)]
#[case::capped_reuses(41, Some(100), true)]
#[case::capped_expires(43, Some(100), false)]
#[case::zero_rejected(0, Some(0), false)]
#[tokio::test]
async fn configured_sidecar_age_controls_reuse(
    #[case] age_hours: i64,
    #[case] requested_hours: Option<u64>,
    #[case] eligible: bool,
    #[values(
        CheckpointMode::Full,
        CheckpointMode::PreferIncremental,
        CheckpointMode::IncrementalOnly
    )]
    mode: CheckpointMode,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: A base with known sidecar ages and a tail with no inherited-file updates.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let original_time = crate::utils::current_time_ms()? - age_hours * 3_600_000;
    for row in &mut root {
        if row["sidecar"].is_object() {
            row["sidecar"]["modificationTime"] = json!(original_time);
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    let guarded = guarded_engine(store.clone(), &inherited);
    let write_engine: &dyn Engine =
        if mode != CheckpointMode::Full && (eligible || mode == CheckpointMode::IncrementalOnly) {
            &guarded
        } else {
            &engine
        };
    let mut options = V2CheckpointOptions::with_sidecars(NonZeroUsize::new(1));
    options.mode = mode;
    options.sidecars.as_mut().unwrap().max_sidecar_age =
        requested_hours.map(|hours| Duration::from_secs(hours * 3600));

    // WHEN: The connector supplies its maximum age with the selected construction mode.
    let result = target.checkpoint(
        write_engine,
        &crate::checkpoint::CheckpointSpec::UseCheckpointPolicy(options),
    );

    // THEN: Full ignores the option, strict skips expired bases, and preferred falls back.
    if requested_hours == Some(0) && mode != CheckpointMode::Full {
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("max_sidecar_age must be positive")
        );
        return Ok(());
    }
    let result = result?;
    if !eligible && mode == CheckpointMode::IncrementalOnly {
        assert_eq!(
            result.outcome,
            CheckpointOutcome::Skipped(CheckpointIneligibility::SidecarAge)
        );
        return Ok(());
    }
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    let reused = eligible && mode != CheckpointMode::Full;
    assert_eq!(
        result.report.completed.unwrap().num_reused_sidecars,
        u64::from(reused)
    );
    if !eligible && mode == CheckpointMode::PreferIncremental {
        assert_eq!(
            result.report.fallback,
            Some(CheckpointIneligibility::SidecarAge)
        );
    }
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[tokio::test]
async fn nested_reuse_preserves_sidecar_age() -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let original_time = crate::utils::current_time_ms()? - 23 * 60 * 60 * 1_000;
    for row in &mut root {
        if row["sidecar"].is_object() {
            row["sidecar"]["modificationTime"] = json!(original_time);
        }
        if row["metaData"].is_object() {
            let config = &mut row["metaData"]["configuration"];
            config["delta.checkpointRetentionDuration"] = json!("interval 7 days");
            config["delta.logRetentionDuration"] = json!("interval 30 days");
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let guarded = guarded_engine(store.clone(), &inherited);
    latest_with_crc(&store, 1).await?.checkpoint(
        &guarded,
        &sidecar_spec(CheckpointMode::PreferIncremental, Some(1)),
    )?;
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert_eq!(sidecars(&root), inherited);
    assert!(
        root.iter()
            .filter(|row| row["sidecar"].is_object())
            .all(|row| row["sidecar"]["modificationTime"] == original_time)
    );
    write_commit_to_store(&store, vec![txn(2)], 2).await?;
    let writer = latest_with_crc(&store, 1)
        .await?
        .create_checkpoint_writer(&engine)?;
    // Longer cleanup retention must not extend the 24-hour window.
    let result = writer.read_reusable_base(
        &guarded,
        &super::super::CheckpointMetrics::disabled(),
        || Ok(original_time + 24 * 60 * 60 * 1_000),
        SIDECAR_REUSE_WINDOW_MS,
    )?;
    assert!(matches!(result, Err(CheckpointIneligibility::SidecarAge)));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn reuse_requires_latest_even_at_the_same_version(
    #[values(false, true)] time_travel: bool,
) -> crate::Result<()> {
    // GIVEN: An append on a table without a CRC.
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    write_commit_to_store(&store, vec![create_add_action("B")], 1).await?;

    // WHEN: Both snapshots see version 1, but only one was requested as latest.
    let builder = Snapshot::builder_for("memory:///");
    let target = if time_travel {
        builder.at_version(1)
    } else {
        builder
    }
    .build(&engine)?;
    assert!(target.crc_at_version().is_none());
    let result = target.checkpoint(
        &engine,
        &sidecar_spec(CheckpointMode::PreferIncremental, None),
    )?;

    // THEN: Only the time travel request falls back.
    assert_eq!(
        result.report.fallback,
        time_travel.then_some(CheckpointIneligibility::HistoricalSnapshot)
    );
    assert_eq!(
        result.report.completed.unwrap().num_reused_sidecars,
        u64::from(!time_travel)
    );
    Ok(())
}
